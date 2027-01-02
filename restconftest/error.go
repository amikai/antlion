package restconftest

import (
	"encoding/json"
	"encoding/xml"
	"net/http"
)

// Error represents one RFC 8040 §7.1 error entry inside an
// ietf-restconf:errors response body.
type Error struct {
	ErrorType    string `json:"error-type" xml:"error-type"`
	ErrorTag     string `json:"error-tag" xml:"error-tag"`
	ErrorAppTag  string `json:"error-app-tag,omitempty" xml:"error-app-tag,omitempty"`
	ErrorPath    string `json:"error-path,omitempty" xml:"error-path,omitempty"`
	ErrorMessage string `json:"error-message,omitempty" xml:"error-message,omitempty"`
}

var _ error = Error{}

// Error implements the error interface.
func (e Error) Error() string {
	msg := "restconftest: " + e.ErrorType + " error " + e.ErrorTag
	if e.ErrorMessage != "" {
		msg += ": " + e.ErrorMessage
	}
	return msg
}

// WriteError writes an RFC 8040 ietf-restconf:errors response with the given
// HTTP status code, negotiating JSON or XML from r.Header.Values("Accept")
// (defaulting to JSON) and omitting the response body on HEAD requests.
// In addition to [MediaTypeJSON] and [MediaTypeXML], negotiation matches the
// generic aliases "application/json", "application/xml", and "text/xml" at
// lower specificity, as well as "application/*" and "*/*" wildcards, honoring
// q-values and q=0 exclusions per RFC 9110 §12.5.1.
func WriteError(w http.ResponseWriter, r *http.Request, status int, errs ...Error) {
	var accept, method string
	if r != nil {
		accept = joinHeader(r.Header, "Accept")
		method = r.Method
	}
	format := negotiateErrorAccept(accept)
	w.Header().Set("Content-Type", format.mediaType())
	w.WriteHeader(status)
	if method != http.MethodHead {
		_, _ = w.Write(marshalErrors(format, errs...))
	}
}

type jsonErrorEnvelope struct {
	Errors struct {
		Error []Error `json:"error"`
	} `json:"ietf-restconf:errors"`
}

type xmlErrorEnvelope struct {
	XMLName xml.Name `xml:"urn:ietf:params:xml:ns:yang:ietf-restconf errors"`
	Error   []Error  `xml:"error"`
}

func marshalErrors(format wireFormat, errs ...Error) []byte {
	if errs == nil {
		errs = []Error{}
	}
	if format == formatXML {
		env := xmlErrorEnvelope{Error: errs}
		b, _ := xml.Marshal(env)
		return b
	}
	var env jsonErrorEnvelope
	env.Errors.Error = errs
	b, _ := json.Marshal(env)
	return b
}

func protocolError(tag, msg string) Error {
	return Error{
		ErrorType:    "protocol",
		ErrorTag:     tag,
		ErrorMessage: msg,
	}
}
