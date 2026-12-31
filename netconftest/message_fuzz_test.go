package netconftest

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/amikai/antlion/internal/lock"
)

type canonXMLToken struct {
	kind  string
	space string
	local string
	attrs []canonXMLAttr
	text  string
}

type canonXMLAttr struct {
	space string
	local string
	value string
}

func normalizeExpandedSpace(space string) string {
	if space == "xml" {
		return xmlNS
	}
	return space
}

func extractSubtreeTokens(t *testing.T, doc []byte, path ...xml.Name) ([]canonXMLToken, bool) {
	t.Helper()
	d := xml.NewDecoder(bytes.NewReader(doc))
	depth := 0
	matched := 0
	recording := false
	var out []canonXMLToken
	appendText := func(s string) {
		if s == "" {
			return
		}
		if n := len(out); n > 0 && out[n-1].kind == "char" {
			out[n-1].text += s
			return
		}
		out = append(out, canonXMLToken{kind: "char", text: s})
	}

	for {
		tok, err := d.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("unexpected xml decode error on validated document: %v\n%s", err, doc)
		}
		switch v := tok.(type) {
		case xml.StartElement:
			name := xml.Name{Space: normalizeExpandedSpace(v.Name.Space), Local: v.Name.Local}
			if recording {
				var attrs []canonXMLAttr
				for _, a := range v.Attr {
					if a.Name.Space == "xmlns" || (a.Name.Space == "" && a.Name.Local == "xmlns") {
						continue
					}
					attrs = append(attrs, canonXMLAttr{
						space: normalizeExpandedSpace(a.Name.Space),
						local: a.Name.Local,
						value: a.Value,
					})
				}
				slices.SortFunc(attrs, func(a, b canonXMLAttr) int {
					if c := strings.Compare(a.space, b.space); c != 0 {
						return c
					}
					return strings.Compare(a.local, b.local)
				})
				out = append(out, canonXMLToken{
					kind:  "start",
					space: name.Space,
					local: name.Local,
					attrs: attrs,
				})
			}
			depth++
			if !recording && matched == depth-1 && matched < len(path) && name == path[matched] {
				matched++
				if matched == len(path) && depth == len(path) {
					recording = true
				}
			}
		case xml.EndElement:
			if recording && depth == len(path) {
				return out, true
			}
			if recording {
				out = append(out, canonXMLToken{
					kind:  "end",
					space: normalizeExpandedSpace(v.Name.Space),
					local: v.Name.Local,
				})
			}
			depth--
			matched = min(matched, depth)
		case xml.CharData:
			if recording {
				appendText(string(v))
			}
		case xml.Comment:
			if recording {
				out = append(out, canonXMLToken{kind: "comment", text: string(v)})
			}
		case xml.ProcInst:
			if recording {
				out = append(out, canonXMLToken{kind: "pi", local: v.Target, text: string(v.Inst)})
			}
		}
	}
	return nil, false
}

func FuzzParseRPCAndNamespaceRewrite(f *testing.F) {
	f.Add([]byte(`<rpc xmlns="` + baseNS + `" message-id="1"><get/></rpc>`))
	f.Add([]byte(`<nc:rpc xmlns:nc="` + baseNS + `" xmlns:app="urn:example:app" message-id="2"><nc:copy-config><nc:target><nc:candidate/></nc:target><nc:source><nc:config><app:root attr="v"><bare/><child xmlns="urn:sub">ok</child></app:root></nc:config></nc:source></nc:copy-config></nc:rpc>`))
	f.Add([]byte(`<nc:rpc xmlns:nc="` + baseNS + `" xmlns:x="urn:x" message-id="3"><nc:edit-config><nc:target><nc:candidate/></nc:target><nc:default-operation>replace</nc:default-operation><nc:test-option>test-then-set</nc:test-option><nc:error-option>rollback-on-error</nc:error-option><nc:config><item x:k="1"/><plain/></nc:config></nc:edit-config></nc:rpc>`))
	f.Add([]byte(`<rpc xmlns="` + baseNS + `" xmlns:xml="http://www.w3.org/XML/1998/namespace" message-id="4"><copy-config><target><running/></target><source><config><msg xml:lang="en">hi</msg><unqual xmlns=""/></config></source></copy-config></rpc>`))
	f.Add([]byte(`<rpc xmlns="` + baseNS + `" xmlns:p="" message-id="5"><get/></rpc>`))
	f.Add([]byte(`<rpc xmlns="` + baseNS + `" xmlns:xmlns="http://www.w3.org/2000/xmlns/" message-id="6"><get/></rpc>`))
	f.Add([]byte(`<rpc xmlns="` + baseNS + `" xmlns:p="http://www.w3.org/XML/1998/namespace" message-id="7"><get/></rpc>`))
	f.Add([]byte(`<rpc xmlns="` + baseNS + `" message-id="8"><get><filter/><filter/></get></rpc>`))
	f.Add([]byte(`<rpc xmlns="` + baseNS + `" message-id="9"><lock><target><running>extra</running></target></lock></rpc>`))
	f.Add([]byte(`<hello xmlns="` + baseNS + `"><capabilities><capability>` + CapBase11 + `</capability></capabilities></hello>`))

	f.Fuzz(func(t *testing.T, raw []byte) {
		if len(raw) > 64<<10 {
			return
		}

		if caps, err := parseClientHello(raw); err == nil {
			for _, c := range caps {
				if c == "" {
					t.Fatalf("parseClientHello returned empty capability for %q", raw)
				}
			}
		}

		p, err := parseRPC(raw)
		if err != nil {
			var pe *rpcParseError
			if errors.As(err, &pe) {
				rendered := errorReply(pe.rpcErr).render(pe.env)
				if verr := validateDocument(rendered); verr != nil {
					t.Fatalf("rendered parse error reply is invalid XML: %v\nraw=%q\nreply=%q", verr, raw, rendered)
				}
			}
			return
		}

		srv := NewUnstartedServer(nil)
		srv.caps = append(DefaultCapabilities(), CapURL, CapRollbackOnError)
		srv.ctx, srv.cancel = context.WithCancel(context.Background())
		defer srv.cancel()
		defer srv.wg.Wait()
		srv.live = make(map[uint32]*session)
		srv.locks = make(map[Datastore]uint32)
		srv.running = `<init xmlns="urn:init"/>`
		srv.startup = `<init xmlns="urn:init"/>`

		se := &session{
			srv:       srv,
			id:        1,
			ctx:       srv.ctx,
			cancel:    srv.cancel,
			wmu:       lock.NewChanMutex(),
			notifWake: make(chan struct{}, 1),
		}
		srv.live[1] = se

		srv.mu.Lock()
		rep, _ := se.builtinLocked(p)
		runXML := srv.configLocked(Running)
		candXML := srv.configLocked(Candidate)
		startXML := srv.configLocked(Startup)
		srv.mu.Unlock()

		rendered := rep.render(p.env)
		if verr := validateDocument(rendered); verr != nil {
			t.Fatalf("rendered reply is invalid XML: %v\nraw=%q\nreply=%q", verr, raw, rendered)
		}
		for _, dsXML := range []string{runXML, candXML, startXML} {
			if ferr := checkFragment(dsXML); ferr != nil {
				t.Fatalf("datastore holds invalid XML fragment after %s: %v\nfragment=%q", p.op.Local, ferr, dsXML)
			}
		}

		if rep.kind != replyOK || p.op.Space != baseNS {
			return
		}

		var (
			cfgPath   []xml.Name
			targetVal string
		)
		switch p.op.Local {
		case "copy-config":
			if len(p.params.Source) == 1 && len(p.params.Target) == 1 {
				srcName, _, srcOK := p.params.Source[0].name()
				dstName, _, dstOK := p.params.Target[0].name()
				if srcOK && dstOK && srcName == "config" {
					cfgPath = []xml.Name{
						{Space: baseNS, Local: "rpc"},
						p.op,
						{Space: baseNS, Local: "source"},
						{Space: baseNS, Local: "config"},
					}
					switch Datastore(dstName) {
					case Running:
						targetVal = runXML
					case Candidate:
						targetVal = candXML
					case Startup:
						targetVal = startXML
					}
				}
			}
		case "edit-config":
			if p.params.Config != nil && p.params.DefaultOperation != nil && *p.params.DefaultOperation == "replace" &&
				(p.params.TestOption == nil || *p.params.TestOption != "test-only") && len(p.params.Target) == 1 {
				dstName, _, dstOK := p.params.Target[0].name()
				if dstOK {
					cfgPath = []xml.Name{
						{Space: baseNS, Local: "rpc"},
						p.op,
						{Space: baseNS, Local: "config"},
					}
					switch Datastore(dstName) {
					case Running:
						targetVal = runXML
					case Candidate:
						targetVal = candXML
					}
				}
			}
		}

		if len(cfgPath) == 0 {
			return
		}
		origTokens, ok := extractSubtreeTokens(t, p.raw, cfgPath...)
		if !ok {
			t.Fatalf("failed to locate inline <config> subtree in %q", p.raw)
		}
		wrappedData := []byte(`<data xmlns="` + baseNS + `">` + targetVal + `</data>`)
		liftedTokens, ok := extractSubtreeTokens(t, wrappedData, xml.Name{Space: baseNS, Local: "data"})
		if !ok {
			t.Fatalf("failed to decode lifted <data> wrapper: %q", wrappedData)
		}
		if len(origTokens) != len(liftedTokens) {
			t.Fatalf("lifted XML token count = %d, want %d\nraw=%q\nlifted=%q", len(liftedTokens), len(origTokens), p.raw, targetVal)
		}
		for i := range origTokens {
			a, b := origTokens[i], liftedTokens[i]
			if a.kind != b.kind || a.space != b.space || a.local != b.local || a.text != b.text || !slices.Equal(a.attrs, b.attrs) {
				t.Fatalf("lifted XML token[%d] mismatch:\n got=%+v\nwant=%+v\nraw=%q\nlifted=%q", i, b, a, p.raw, targetVal)
			}
		}
	})
}
