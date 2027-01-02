package restconftest

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestNegotiateErrorAcceptRFC9110(t *testing.T) {
	e := Error{ErrorType: "protocol", ErrorTag: "invalid-value", ErrorMessage: "bad"}
	cases := []struct {
		name   string
		accept string
		want   string
	}{
		{"json_q0_star_star", "application/yang-data+json;q=0, */*;q=1", MediaTypeXML},
		{"json_q0_app_star", "application/yang-data+json;q=0, application/*;q=1", MediaTypeXML},
		{"wildcard_higher_q_selects_xml", "application/yang-data+json;q=0.2, */*;q=0.8", MediaTypeXML},
		{"exact_xml_0.5_overrides_generic_xml_0.9", "application/yang-data+xml;q=0.5, application/yang-data+json;q=0.7, application/xml;q=0.9", MediaTypeJSON},
		{"exact_json_0.5_overrides_generic_json_0.9", "application/yang-data+json;q=0.5, application/json;q=0.9, application/yang-data+xml;q=0.7", MediaTypeXML},
		{"q_nan_ignored_falls_back_to_xml", "application/yang-data+json;q=NaN, application/yang-data+xml;q=0.5", MediaTypeXML},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/restconf/data/x", nil)
			req.Header.Set("Accept", tc.accept)
			WriteError(rec, req, http.StatusBadRequest, e)
			if got := rec.Header().Get("Content-Type"); got != tc.want {
				t.Errorf("Accept %q => Content-Type=%q, want %q", tc.accept, got, tc.want)
			}
		})
	}
}

func TestSendRawAndRespondErrorStripStaleHeaders(t *testing.T) {
	run := func(t *testing.T, hook func(*Exchange)) http.Header {
		t.Helper()
		srv := NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", MediaTypeXML)
			w.Header().Set("Content-Language", "en")
			w.Header().Set("ETag", `"v1"`)
			w.Header().Set("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
			w.Header().Set("Location", "/restconf/data/item")
			w.Header().Set("Content-Disposition", `attachment; filename="a.xml"`)
			_, _ = w.Write([]byte("<ok/>"))
		}))
		srv.SetOnRequest(hook)
		resp, err := srv.Client().Get(srv.URL + "/x")
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		return resp.Header
	}

	t.Run("SendRaw_empty_content_type", func(t *testing.T) {
		hdr := run(t, func(ex *Exchange) {
			ex.SendRaw(http.StatusNoContent, "", nil)
		})
		for _, k := range []string{"Content-Type", "Content-Language", "ETag", "Last-Modified", "Location", "Content-Disposition"} {
			if v := hdr.Get(k); v != "" {
				t.Errorf("SendRaw(204, \"\", nil) retained %s=%q", k, v)
			}
		}
	})

	t.Run("RespondError", func(t *testing.T) {
		hdr := run(t, func(ex *Exchange) {
			ex.RespondError(http.StatusInternalServerError, Error{ErrorType: "application", ErrorTag: "operation-failed"})
		})
		if got := hdr.Get("Content-Type"); got != MediaTypeJSON {
			t.Errorf("RespondError Content-Type=%q, want %q", got, MediaTypeJSON)
		}
		for _, k := range []string{"Content-Language", "ETag", "Last-Modified", "Location", "Content-Disposition"} {
			if v := hdr.Get(k); v != "" {
				t.Errorf("RespondError retained %s=%q", k, v)
			}
		}
	})
}

func TestNonCanonicalResponseHeaderOverridesWithoutDuplicating(t *testing.T) {
	srv := NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", MediaTypeJSON)
		w.Header().Add("Link", "<a>; rel=next")
		w.Header().Add("Link", "<b>; rel=prev")
		_, _ = w.Write([]byte(`{}`))
	}))
	srv.SetOnRequest(func(ex *Exchange) {
		ex.ResponseHeaders["content-type"] = []string{"text/plain"}
	})
	resp, err := srv.Client().Get(srv.URL + "/x")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	if vals := resp.Header.Values("Content-Type"); len(vals) != 1 || vals[0] != "text/plain" {
		t.Fatalf("Content-Type values = %v, want [text/plain]", vals)
	}
	if links := resp.Header.Values("Link"); len(links) != 2 {
		t.Fatalf("Link values = %v, want 2 preserved values", links)
	}
}

func TestHandlerNonCanonicalHeaderOverriddenByCanonicalHookKey(t *testing.T) {
	srv := NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header()["x-custom"] = []string{"from-handler"}
		_, _ = w.Write([]byte(`{}`))
	}))
	srv.SetOnRequest(func(ex *Exchange) {
		if got := ex.ResponseHeaders["X-Custom"]; len(got) != 1 || got[0] != "from-handler" {
			t.Errorf("pre-populated X-Custom = %v, want [from-handler]", got)
		}
		ex.ResponseHeaders["X-Custom"] = []string{"from-hook"}
	})
	resp, err := srv.Client().Get(srv.URL + "/x")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()

	if vals := resp.Header.Values("X-Custom"); len(vals) != 1 || vals[0] != "from-hook" {
		t.Fatalf("X-Custom values = %v, want [from-hook]", vals)
	}
}

func TestExpect100ContinueOver10MiBReturns413Immediately(t *testing.T) {
	srv := NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	conn, err := net.DialTimeout("tcp", srv.Addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	_, err = fmt.Fprintf(conn, "POST /restconf/data/big HTTP/1.1\r\nHost: %s\r\nContent-Length: %d\r\nExpect: 100-continue\r\nConnection: close\r\n\r\n", srv.Addr, maxRequestBodyBytes+1)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("ReadResponse: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("Expect: 100-continue with >10MiB got %d, want 413", resp.StatusCode)
	}
}
