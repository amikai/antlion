package restconftest

import (
	"math"
	"strings"
)

// Standard RESTCONF media types (RFC 8040 §5.2 & §6.3, RFC 8072 §4.2, RFC 6415).
const (
	MediaTypeJSON          = "application/yang-data+json"
	MediaTypeXML           = "application/yang-data+xml"
	MediaTypeYANGPatchJSON = "application/yang-patch+json"
	MediaTypeYANGPatchXML  = "application/yang-patch+xml"
	MediaTypeEventStream   = "text/event-stream"
	MediaTypeHostMeta      = "application/xrd+xml"
)

type wireFormat uint8

const (
	formatJSON wireFormat = iota
	formatXML
)

func (f wireFormat) mediaType() string {
	if f == formatXML {
		return MediaTypeXML
	}
	return MediaTypeJSON
}

func parseAcceptPart(part string) (media string, q float64, ok bool) {
	part = strings.TrimSpace(part)
	if part == "" {
		return "", 0, false
	}
	media = part
	q = 1.0
	if semi := strings.IndexByte(part, ';'); semi >= 0 {
		media = strings.TrimSpace(part[:semi])
		for param := range strings.SplitSeq(part[semi+1:], ";") {
			param = strings.TrimSpace(param)
			if param == "" {
				continue
			}
			k, v, hasEq := strings.Cut(param, "=")
			if hasEq && strings.EqualFold(strings.TrimSpace(k), "q") {
				parsed, valid := parseQValue(strings.TrimSpace(v))
				if !valid || math.IsNaN(parsed) {
					return "", 0, false
				}
				q = parsed
			}
		}
	}
	return strings.ToLower(media), q, true
}

func negotiateErrorAccept(accept string) wireFormat {
	accept = strings.TrimSpace(accept)
	if accept == "" {
		return formatJSON
	}
	// RFC 9110 §12.5.1: evaluate each candidate representation by its most
	// specific matching media range (exact > generic alias > application/* > */*),
	// honoring q=0 exclusions before comparing the resulting quality values.
	jsonSpec, jsonQ := -1, 0.0
	xmlSpec, xmlQ := -1, 0.0
	update := func(bestSpec *int, bestQ *float64, spec int, q float64) {
		if math.IsNaN(q) {
			return
		}
		if spec > *bestSpec || (spec == *bestSpec && q > *bestQ) {
			*bestSpec = spec
			*bestQ = q
		}
	}

	for part := range strings.SplitSeq(accept, ",") {
		media, q, ok := parseAcceptPart(part)
		if !ok || math.IsNaN(q) {
			continue
		}
		switch media {
		case MediaTypeJSON:
			update(&jsonSpec, &jsonQ, 3, q)
		case MediaTypeXML:
			update(&xmlSpec, &xmlQ, 3, q)
		case "application/json":
			update(&jsonSpec, &jsonQ, 2, q)
		case "application/xml", "text/xml":
			update(&xmlSpec, &xmlQ, 2, q)
		case "application/*":
			update(&jsonSpec, &jsonQ, 1, q)
			update(&xmlSpec, &xmlQ, 1, q)
		case "*/*":
			update(&jsonSpec, &jsonQ, 0, q)
			update(&xmlSpec, &xmlQ, 0, q)
		}
	}

	jsonOK := jsonSpec >= 0 && jsonQ > 0
	xmlOK := xmlSpec >= 0 && xmlQ > 0
	switch {
	case xmlOK && !jsonOK:
		return formatXML
	case jsonOK && !xmlOK:
		return formatJSON
	case !jsonOK && !xmlOK:
		return formatJSON
	case xmlQ > jsonQ:
		return formatXML
	case jsonQ > xmlQ:
		return formatJSON
	case xmlSpec > jsonSpec:
		return formatXML
	default:
		return formatJSON
	}
}

func parseQValue(s string) (float64, bool) {
	if s == "" || len(s) > 5 {
		return 0, false
	}
	if s == "1" || s == "1.0" || s == "1.00" || s == "1.000" {
		return 1.0, true
	}
	if s == "0" || s == "0.0" || s == "0.00" || s == "0.000" {
		return 0.0, true
	}
	if !strings.HasPrefix(s, "0.") || len(s) < 3 {
		return 0, false
	}
	frac := 0.0
	div := 10.0
	for i := 2; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		frac += float64(c-'0') / div
		div *= 10.0
	}
	return frac, true
}
