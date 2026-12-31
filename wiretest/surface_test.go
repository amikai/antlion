package wiretest_test

import (
	"fmt"
	"net"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/amikai/testkit/wiretest"
)

type surfaceAuditSpec struct {
	name        string
	stdType     reflect.Type
	wireType    reflect.Type
	implemented []string
	deferred    map[string]string
	osOnly      map[string]string
	extensions  map[string]string
}

func methodSignatureKey(fn reflect.Type) string {
	var inTypes []string
	for i := 1; i < fn.NumIn(); i++ {
		if fn.IsVariadic() && i == fn.NumIn()-1 {
			inTypes = append(inTypes, "..."+fn.In(i).Elem().String())
		} else {
			inTypes = append(inTypes, fn.In(i).String())
		}
	}
	var outTypes []string
	for i := 0; i < fn.NumOut(); i++ {
		outTypes = append(outTypes, fn.Out(i).String())
	}
	return fmt.Sprintf("(%s) -> (%s)", strings.Join(inTypes, ", "), strings.Join(outTypes, ", "))
}

func methodsMatchExcludingReceiver(a, b reflect.Type) bool {
	if a.IsVariadic() != b.IsVariadic() || a.NumIn() != b.NumIn() || a.NumOut() != b.NumOut() {
		return false
	}
	for i := 1; i < a.NumIn(); i++ {
		if a.In(i) != b.In(i) {
			return false
		}
	}
	for i := 0; i < a.NumOut(); i++ {
		if a.Out(i) != b.Out(i) {
			return false
		}
	}
	return true
}

func exportedMethods(typ reflect.Type) map[string]reflect.Method {
	out := make(map[string]reflect.Method, typ.NumMethod())
	for i := 0; i < typ.NumMethod(); i++ {
		m := typ.Method(i)
		if m.IsExported() {
			out[m.Name] = m
		}
	}
	return out
}

func auditMethodSurface(spec surfaceAuditSpec) []string {
	var errs []string
	stdMethods := exportedMethods(spec.stdType)
	wireMethods := exportedMethods(spec.wireType)

	implSet := make(map[string]bool, len(spec.implemented))
	for _, name := range spec.implemented {
		if implSet[name] {
			errs = append(errs, fmt.Sprintf("duplicate implemented entry %q", name))
		}
		implSet[name] = true
		if _, dup := spec.deferred[name]; dup {
			errs = append(errs, fmt.Sprintf("%q listed in both implemented and deferred", name))
		}
		if _, dup := spec.osOnly[name]; dup {
			errs = append(errs, fmt.Sprintf("%q listed in both implemented and osOnly", name))
		}
	}
	for name, reason := range spec.deferred {
		if strings.TrimSpace(reason) == "" {
			errs = append(errs, fmt.Sprintf("deferred method %q must record a non-empty reason", name))
		}
		if _, dup := spec.osOnly[name]; dup {
			errs = append(errs, fmt.Sprintf("%q listed in both deferred and osOnly", name))
		}
	}
	for name, reason := range spec.osOnly {
		if strings.TrimSpace(reason) == "" {
			errs = append(errs, fmt.Sprintf("osOnly method %q must record a non-empty reason", name))
		}
	}
	for name, reason := range spec.extensions {
		if strings.TrimSpace(reason) == "" {
			errs = append(errs, fmt.Sprintf("extension method %q must record a non-empty reason", name))
		}
		if implSet[name] {
			errs = append(errs, fmt.Sprintf("extension method %q overlaps with implemented stdlib method", name))
		}
	}

	var stdNames []string
	for name := range stdMethods {
		stdNames = append(stdNames, name)
	}
	slices.Sort(stdNames)
	for _, name := range stdNames {
		_, isDef := spec.deferred[name]
		_, isOS := spec.osOnly[name]
		if !implSet[name] && !isDef && !isOS {
			errs = append(errs, fmt.Sprintf("uncategorized stdlib method %s.%s %s", spec.stdType, name, methodSignatureKey(stdMethods[name].Type)))
		}
	}

	for _, name := range spec.implemented {
		stdM, okStd := stdMethods[name]
		if !okStd {
			errs = append(errs, fmt.Sprintf("implemented method %q does not exist on %s", name, spec.stdType))
			continue
		}
		wireM, okWire := wireMethods[name]
		if !okWire {
			errs = append(errs, fmt.Sprintf("implemented method %q is missing on %s", name, spec.wireType))
			continue
		}
		if !methodsMatchExcludingReceiver(stdM.Type, wireM.Type) {
			errs = append(errs, fmt.Sprintf("signature mismatch for %q: %s has %s, %s has %s",
				name, spec.wireType, methodSignatureKey(wireM.Type), spec.stdType, methodSignatureKey(stdM.Type)))
		}
	}
	for name := range spec.deferred {
		if _, okStd := stdMethods[name]; !okStd {
			errs = append(errs, fmt.Sprintf("deferred method %q does not exist on %s", name, spec.stdType))
		}
		if _, okWire := wireMethods[name]; okWire {
			errs = append(errs, fmt.Sprintf("deferred method %q is now present on %s; move it to implemented in surface_test.go", name, spec.wireType))
		}
	}
	for name := range spec.osOnly {
		if _, okStd := stdMethods[name]; !okStd {
			errs = append(errs, fmt.Sprintf("osOnly method %q does not exist on %s", name, spec.stdType))
		}
		if _, okWire := wireMethods[name]; okWire {
			errs = append(errs, fmt.Sprintf("osOnly method %q is unexpectedly present on %s", name, spec.wireType))
		}
	}

	var wireNames []string
	for name := range wireMethods {
		wireNames = append(wireNames, name)
	}
	slices.Sort(wireNames)
	for _, name := range wireNames {
		if implSet[name] {
			continue
		}
		if _, okExt := spec.extensions[name]; !okExt {
			errs = append(errs, fmt.Sprintf("unrecorded exported method %s.%s %s", spec.wireType, name, methodSignatureKey(wireMethods[name].Type)))
		}
	}
	for name := range spec.extensions {
		if _, okWire := wireMethods[name]; !okWire {
			errs = append(errs, fmt.Sprintf("recorded extension method %q does not exist on %s", name, spec.wireType))
		}
	}
	return errs
}

func commonUDPDeferred() map[string]string {
	return map[string]string{
		"ReadFromUDP":         "typed *net.UDPAddr read helper deferred (issue #65)",
		"ReadFromUDPAddrPort": "netip.AddrPort allocation-free read helper deferred (issue #65)",
		"ReadMsgUDP":          "ancillary OOB control-message UDP read deferred (issue #65)",
		"ReadMsgUDPAddrPort":  "ancillary OOB netip.AddrPort UDP read deferred (issue #65)",
		"SetReadBuffer":       "OS SO_RCVBUF setter deferred; PacketConfig.QueueCap bounds receive queues (issue #65)",
		"SetWriteBuffer":      "OS SO_SNDBUF setter deferred (issue #65)",
		"WriteMsgUDP":         "ancillary OOB control-message UDP write deferred (issue #65)",
		"WriteMsgUDPAddrPort": "ancillary OOB netip.AddrPort UDP write deferred (issue #65)",
		"WriteToUDP":          "typed *net.UDPAddr write helper deferred (issue #65)",
		"WriteToUDPAddrPort":  "netip.AddrPort allocation-free write helper deferred (issue #65)",
	}
}

func commonOSDescriptorOnly() map[string]string {
	return map[string]string{
		"File":        "duplicates an OS file descriptor (*os.File), unavailable for in-memory transports",
		"SyscallConn": "exposes raw OS socket control (syscall.RawConn), unavailable for in-memory transports",
	}
}

func TestStdlibMethodSurfaceAudit(t *testing.T) {
	udpImplemented := []string{
		"Close",
		"LocalAddr",
		"Read",
		"ReadFrom",
		"RemoteAddr",
		"SetDeadline",
		"SetReadDeadline",
		"SetWriteDeadline",
		"Write",
		"WriteTo",
	}

	specs := []surfaceAuditSpec{
		{
			name:     "TCPConn_vs_StreamConn",
			stdType:  reflect.TypeFor[*net.TCPConn](),
			wireType: reflect.TypeFor[*wiretest.StreamConn](),
			implemented: []string{
				"Close",
				"CloseRead",
				"CloseWrite",
				"LocalAddr",
				"Read",
				"RemoteAddr",
				"SetDeadline",
				"SetLinger",
				"SetReadDeadline",
				"SetWriteDeadline",
				"Write",
			},
			deferred: map[string]string{
				"MultipathTCP":       "MPTCP kernel path status is out of scope for virtual streams (issue #65)",
				"ReadFrom":           "io.ReaderFrom fast path deferred; io.Copy uses Read and Write (issue #65)",
				"SetKeepAlive":       "TCP keep-alive toggle deferred (issue #65)",
				"SetKeepAliveConfig": "TCP keep-alive probe config deferred (issue #65)",
				"SetKeepAlivePeriod": "TCP keep-alive period setter deferred (issue #65)",
				"SetNoDelay":         "TCP_NODELAY toggle deferred; StreamConn never coalesces on a Nagle timer (issue #65)",
				"SetReadBuffer":      "OS SO_RCVBUF setter deferred; StreamConn exposes SetReadBufferSize (issue #65)",
				"SetWriteBuffer":     "OS SO_SNDBUF setter deferred; StreamConn buffers per inbound half (issue #65)",
				"WriteTo":            "io.WriterTo fast path deferred; io.Copy uses Read and Write (issue #65)",
			},
			osOnly: commonOSDescriptorOnly(),
			extensions: map[string]string{
				"DropNext":          "arms directional silent, close, or reset drop on the next non-empty transfer",
				"Fail":              "injects sticky directional error into subsequent Read or Write calls",
				"Fault":             "returns a snapshot of the active StreamFault configuration",
				"Reset":             "aborts both directions with syscall.ECONNRESET like a TCP RST",
				"SetFault":          "dynamically replaces the StreamFault configuration",
				"SetReadBufferSize": "dynamically resizes inbound buffer capacity for deterministic backpressure tests",
				"Stall":             "pauses or resumes directional Read or Write transfers",
			},
		},
		{
			name:     "TCPConn_vs_FaultConn",
			stdType:  reflect.TypeFor[*net.TCPConn](),
			wireType: reflect.TypeFor[*wiretest.FaultConn](),
			implemented: []string{
				"Close",
				"CloseRead",
				"CloseWrite",
				"LocalAddr",
				"Read",
				"RemoteAddr",
				"SetDeadline",
				"SetLinger",
				"SetReadDeadline",
				"SetWriteDeadline",
				"Write",
			},
			deferred: map[string]string{
				"MultipathTCP":       "MPTCP kernel path status is out of scope for FaultConn wrappers (issue #65)",
				"ReadFrom":           "io.ReaderFrom fast path avoided so FaultConn intercepts per-chunk reads and writes (issue #65)",
				"SetKeepAlive":       "TCP keep-alive forwarding deferred (issue #65)",
				"SetKeepAliveConfig": "TCP keep-alive config forwarding deferred (issue #65)",
				"SetKeepAlivePeriod": "TCP keep-alive period forwarding deferred (issue #65)",
				"SetNoDelay":         "TCP_NODELAY forwarding deferred (issue #65)",
				"SetReadBuffer":      "OS SO_RCVBUF forwarding deferred; FaultConn forwards SetReadBufferSize (issue #65)",
				"SetWriteBuffer":     "OS SO_SNDBUF forwarding deferred (issue #65)",
				"WriteTo":            "io.WriterTo fast path avoided so FaultConn intercepts per-chunk reads and writes (issue #65)",
			},
			osOnly: commonOSDescriptorOnly(),
			extensions: map[string]string{
				"DropNext":          "arms directional silent, close, or reset drop on the next non-empty transfer",
				"Fail":              "injects sticky directional error into subsequent Read or Write calls",
				"Fault":             "returns a snapshot of the active StreamFault configuration",
				"Reset":             "aborts underlying connection via Reset() or SetLinger(0)+Close()",
				"SetFault":          "dynamically replaces the StreamFault configuration",
				"SetReadBufferSize": "forwards inbound read-buffer sizing to the underlying stream connection",
				"Stall":             "pauses or resumes directional Read or Write transfers",
			},
		},
		{
			name:     "TCPListener_vs_StreamListener",
			stdType:  reflect.TypeFor[*net.TCPListener](),
			wireType: reflect.TypeFor[*wiretest.StreamListener](),
			implemented: []string{
				"Accept",
				"Addr",
				"Close",
				"SetDeadline",
			},
			deferred: map[string]string{},
			osOnly: map[string]string{
				"AcceptTCP":   "returns concrete *net.TCPConn backed by an OS socket descriptor",
				"File":        "duplicates an OS listener file descriptor (*os.File)",
				"SyscallConn": "exposes raw OS listener socket control (syscall.RawConn)",
			},
			extensions: map[string]string{
				"Config":      "returns the active StreamConfig applied to accepted connections",
				"DialContext": "dials the listener directly in standalone mode or via parent Net",
				"Faults":      "returns per-connection StreamFault snapshots drawn on Accept",
				"SetConfig":   "updates the StreamConfig applied to future connections",
				"SetOnAccept": "installs a per-connection callback invoked before Accept returns",
				"Stats":       "returns listener-attributed TCP dial and block timeout counters",
			},
		},
		{
			name:     "TCPListener_vs_PipeListener",
			stdType:  reflect.TypeFor[*net.TCPListener](),
			wireType: reflect.TypeFor[*wiretest.PipeListener](),
			implemented: []string{
				"Accept",
				"Addr",
				"Close",
				"SetDeadline",
			},
			deferred: map[string]string{},
			osOnly: map[string]string{
				"AcceptTCP":   "returns concrete *net.TCPConn backed by an OS socket descriptor",
				"File":        "duplicates an OS listener file descriptor (*os.File)",
				"SyscallConn": "exposes raw OS listener socket control (syscall.RawConn)",
			},
			extensions: map[string]string{
				"DialContext":       "pairs caller directly with Accept over a new buffered StreamConn stream",
				"SetReadBufferSize": "configures initial per-direction buffer size for newly dialed StreamConn pairs",
			},
		},
		{
			name:     "TCPListener_vs_FaultListener",
			stdType:  reflect.TypeFor[*net.TCPListener](),
			wireType: reflect.TypeFor[*wiretest.FaultListener](),
			implemented: []string{
				"Accept",
				"Addr",
				"Close",
				"SetDeadline",
			},
			deferred: map[string]string{},
			osOnly: map[string]string{
				"AcceptTCP":   "returns concrete *net.TCPConn backed by an OS socket descriptor",
				"File":        "duplicates an OS listener file descriptor (*os.File)",
				"SyscallConn": "exposes raw OS listener socket control (syscall.RawConn)",
			},
			extensions: map[string]string{
				"DialContext": "forwards DialContext to the underlying listener when supported",
				"SetFault":    "replaces the StreamFault configuration applied to future accepted connections",
			},
		},
		{
			name:        "UDPConn_vs_PacketEndpoint",
			stdType:     reflect.TypeFor[*net.UDPConn](),
			wireType:    reflect.TypeFor[*wiretest.PacketEndpoint](),
			implemented: udpImplemented,
			deferred:    commonUDPDeferred(),
			osOnly:      commonOSDescriptorOnly(),
			extensions: map[string]string{
				"DialContext": "allocates an ephemeral UDP port on parent Net and returns a connected PacketEndpoint",
				"TryReadFrom": "dequeues one delivered datagram without blocking or checking deadlines",
			},
		},
		{
			name:        "UDPConn_vs_PacketConn",
			stdType:     reflect.TypeFor[*net.UDPConn](),
			wireType:    reflect.TypeFor[*wiretest.PacketConn](),
			implemented: udpImplemented,
			deferred:    commonUDPDeferred(),
			osOnly:      commonOSDescriptorOnly(),
			extensions: map[string]string{
				"DialContext": "explicitly rejects dial fallback on point-to-point PacketConn pairs",
			},
		},
		{
			name:        "UDPConn_vs_FaultPacketConn",
			stdType:     reflect.TypeFor[*net.UDPConn](),
			wireType:    reflect.TypeFor[*wiretest.FaultPacketConn](),
			implemented: udpImplemented,
			deferred:    commonUDPDeferred(),
			osOnly:      commonOSDescriptorOnly(),
			extensions: map[string]string{
				"DialContext": "forwards DialContext to the underlying PacketConn when supported",
				"SetFault":    "dynamically replaces the PacketFault configuration",
			},
		},
	}

	for _, spec := range specs {
		t.Run(spec.name, func(t *testing.T) {
			if errs := auditMethodSurface(spec); len(errs) > 0 {
				t.Fatalf("method-surface audit failed:\n  - %s", strings.Join(errs, "\n  - "))
			}
		})
	}
}

type fakeStdSurface struct{}

func (*fakeStdSurface) Kept(int) error      { return nil }
func (*fakeStdSurface) WrongSig(int) error  { return nil }
func (*fakeStdSurface) Deferred()           {}
func (*fakeStdSurface) OSOnly()             {}
func (*fakeStdSurface) Uncategorized() bool { return false }

type fakeWireSurface struct{}

func (*fakeWireSurface) Kept(int) error       { return nil }
func (*fakeWireSurface) WrongSig(int64) error { return nil }
func (*fakeWireSurface) Deferred()            {}
func (*fakeWireSurface) UnrecordedExt()       {}

func TestSurfaceAuditDetectsDrift(t *testing.T) {
	errs := auditMethodSurface(surfaceAuditSpec{
		name:        "synthetic",
		stdType:     reflect.TypeFor[*fakeStdSurface](),
		wireType:    reflect.TypeFor[*fakeWireSurface](),
		implemented: []string{"Kept", "WrongSig", "OSOnly"},
		deferred:    map[string]string{"Deferred": "still listed as deferred"},
		osOnly:      map[string]string{},
		extensions:  map[string]string{},
	})

	joined := strings.Join(errs, "\n")
	for _, wantSub := range []string{
		"uncategorized stdlib method",
		"signature mismatch for \"WrongSig\"",
		"implemented method \"OSOnly\" is missing",
		"deferred method \"Deferred\" is now present",
		"unrecorded exported method",
	} {
		if !strings.Contains(joined, wantSub) {
			t.Fatalf("expected audit failure containing %q, got:\n%s", wantSub, joined)
		}
	}
}
