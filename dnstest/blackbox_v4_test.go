package dnstest

import (
	"bytes"
	"net/http"
	"testing"
	"time"
)

func TestDanglingCNAMEReturnsNXDomain(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	core := newServerCore()
	core.addRecord(RecordCNAME("alias.example.", "missing.example.", 60))
	core.addRecord(RecordCNAME("to-ent.example.", "mid.example.", 60))
	core.addRecord(RecordA("leaf.mid.example.", "192.0.2.1", 60))

	// Dangling CNAME -> NXDOMAIN with CNAME answer (RFC 6604 §3).
	qWire, err := (Message{
		Header:    Header{ID: 1, Opcode: OpcodeQuery},
		Questions: []Question{{Name: "alias.example.", Type: TypeA, Class: ClassIN}},
	}).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	res := core.step(now, coreQuery{Wire: qWire, Network: "udp"})
	resp, err := ParseMessage(res.Wire)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Header.RCode != RCodeNXDomain || len(resp.Answers) != 1 || resp.Answers[0].Type != TypeCNAME {
		t.Fatalf("dangling CNAME got (rcode=%v, answers=%+v), want (NXDOMAIN, 1 CNAME)", resp.Header.RCode, resp.Answers)
	}

	// CNAME pointing to an existing ENT -> NOERROR with CNAME answer.
	entWire, err := (Message{
		Header:    Header{ID: 2, Opcode: OpcodeQuery},
		Questions: []Question{{Name: "to-ent.example.", Type: TypeA, Class: ClassIN}},
	}).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	entRes := core.step(now, coreQuery{Wire: entWire, Network: "udp"})
	entResp, err := ParseMessage(entRes.Wire)
	if err != nil {
		t.Fatal(err)
	}
	if entResp.Header.RCode != RCodeNoError || len(entResp.Answers) != 1 || entResp.Answers[0].Type != TypeCNAME {
		t.Fatalf("CNAME to ENT got (rcode=%v, answers=%+v), want (NOERROR, 1 CNAME)", entResp.Header.RCode, entResp.Answers)
	}
}

func TestZoneExistenceAndENTRespectClass(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	core := newServerCore()
	rec := RecordTXT("sub.version.bind.", 60, "test")
	rec.Class = ClassCH
	core.addRecord(rec)

	query := func(name string, qt Type, qc Class) RCode {
		t.Helper()
		w, err := (Message{
			Header:    Header{ID: 1, Opcode: OpcodeQuery},
			Questions: []Question{{Name: name, Type: qt, Class: qc}},
		}).MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		res := core.step(now, coreQuery{Wire: w, Network: "udp"})
		resp, err := ParseMessage(res.Wire)
		if err != nil {
			t.Fatal(err)
		}
		return resp.Header.RCode
	}

	if rc := query("sub.version.bind.", TypeTXT, ClassIN); rc != RCodeNXDomain {
		t.Fatalf("ClassIN owner query on ClassCH-only record = %v, want NXDOMAIN", rc)
	}
	if rc := query("version.bind.", TypeA, ClassIN); rc != RCodeNXDomain {
		t.Fatalf("ClassIN ENT query on ClassCH-only subtree = %v, want NXDOMAIN", rc)
	}
	if rc := query(".", TypeA, ClassIN); rc != RCodeNXDomain {
		t.Fatalf("ClassIN root ENT query on ClassCH-only zone = %v, want NXDOMAIN", rc)
	}
	if rc := query("version.bind.", TypeA, ClassCH); rc != RCodeNoError {
		t.Fatalf("ClassCH ENT query on ClassCH subtree = %v, want NOERROR", rc)
	}
	if rc := query("version.bind.", TypeA, ClassANY); rc != RCodeNoError {
		t.Fatalf("ClassANY ENT query on ClassCH subtree = %v, want NOERROR", rc)
	}
}

func TestDoHAcceptQNaNSkipped(t *testing.T) {
	srv := NewDoHServer(t)
	srv.AddRecord(RecordA("nan.test.", "192.0.2.1", 60))

	qWire, err := (Message{
		Header:    Header{ID: 1, Opcode: OpcodeQuery, RecursionDesired: true},
		Questions: []Question{{Name: "nan.test.", Type: TypeA, Class: ClassIN}},
	}).MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, srv.URL, bytes.NewReader(qWire))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", MediaTypeDNSMessage)
	req.Header.Set("Accept", "application/dns-message; q=NaN, */*")

	resp, err := srv.HTTPClient().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("DoH Accept q=NaN status = %d, want 200 OK", resp.StatusCode)
	}
}
