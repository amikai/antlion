package sshtest

import (
	"slices"
	"strings"
	"testing"
)

type fuzzShellOutcome struct {
	output       string
	finalMode    string
	finalPending string
	connCloses   int
	exitStatuses []uint32
	commands     []Command
}

func splitFuzzChunks(stream, splitPattern []byte) []string {
	if len(stream) == 0 {
		return nil
	}
	if len(splitPattern) == 0 {
		return []string{string(stream)}
	}
	var chunks []string
	pos := 0
	for i := 0; pos < len(stream); i++ {
		step := int(splitPattern[i%len(splitPattern)]%7) + 1
		end := min(pos+step, len(stream))
		chunks = append(chunks, string(stream[pos:end]))
		pos = end
	}
	return chunks
}

func runFuzzShellOnce(t *testing.T, chunks []string, flags uint8) fuzzShellOutcome {
	t.Helper()
	modes, _ := formalHierarchy()
	outputs := map[string]string{
		"show":    "line1\nline2",
		"empty":   "",
		"banner2": "ok\r\ndone\n",
	}
	srv, se, conn, ch := newFormalSession(t, modes, outputs, chunks...)
	srv.banner = ""
	if flags&1 != 0 {
		srv.banner = "Welcome\nto device"
	}
	echoState := flags&2 == 0
	srv.SetEcho(echoState)

	srv.SetOnCommand(func(e *Exchange) {
		switch e.Line {
		case "echo on":
			echoState = true
			srv.SetEcho(true)
			e.Output = "echo=on"
		case "echo off":
			echoState = false
			srv.SetEcho(false)
			e.Output = "echo=off"
		case "toggle":
			echoState = !echoState
			srv.SetEcho(echoState)
			e.Output = ""
		case "raw":
			e.SendRaw([]byte("RAW-1\nRAW-2"))
		case "chunks":
			e.SendChunks(Chunk{Data: "c1:"}, Chunk{Data: "c2\r\n"})
		case "drop":
			e.Drop()
		case "hop":
			e.Output = "hopping"
			e.NextMode = "conf"
		case "bye":
			if flags&4 != 0 {
				e.Output = "closing"
				e.CloseConn = true
			}
		}
	})

	se.runShell()

	var finalMode, finalPending string
	if se.mode != nil {
		finalMode = se.mode.Name
	}
	if se.pending != nil {
		finalPending = se.pending.Name
	}
	cmds := srv.Commands()
	for i := range cmds {
		cmds[i].ReceivedAt = cmds[0].ReceivedAt
	}
	return fuzzShellOutcome{
		output:       ch.out.String(),
		finalMode:    finalMode,
		finalPending: finalPending,
		connCloses:   conn.closes,
		exitStatuses: slices.Clone(ch.exitStatuses),
		commands:     cmds,
	}
}

func FuzzShellStream(f *testing.F) {
	f.Add([]byte("enable\r\nsec1\r\nshow\r\nconf t\r\nsec2\r\nend\r\ndisable\r\n"), []byte{1, 2, 1, 3}, uint8(0))
	f.Add([]byte("enable\r\nwrong\r\necho off\r\nenable\r\nsec1\r\necho on\r\nshow\n"), []byte{1}, uint8(1))
	f.Add([]byte("hop\rsec2\nchunks\r\nraw\ndrop\n\r\n\r\nbye\r\nafter\n"), []byte{1, 1, 2, 5, 1}, uint8(7))
	f.Add([]byte("toggle\r\nshow\r\ntoggle\nshow\rpartial"), []byte{2, 1, 1}, uint8(2))
	f.Add([]byte("\r\n\r\n\n\r"), []byte{1}, uint8(3))

	f.Fuzz(func(t *testing.T, stream, splits []byte, flags uint8) {
		if len(stream) > 4096 {
			stream = stream[:4096]
		}
		whole := runFuzzShellOnce(t, []string{string(stream)}, flags)
		chunked := runFuzzShellOnce(t, splitFuzzChunks(stream, splits), flags)

		if chunked.output != whole.output {
			t.Fatalf("chunk-split transcript mismatch:\nchunked=%q\nwhole  =%q", chunked.output, whole.output)
		}
		if chunked.finalMode != whole.finalMode || chunked.finalPending != whole.finalPending {
			t.Fatalf("chunk-split mode state mismatch: got (%q, %q), want (%q, %q)",
				chunked.finalMode, chunked.finalPending, whole.finalMode, whole.finalPending)
		}
		if chunked.connCloses != whole.connCloses || !slices.Equal(chunked.exitStatuses, whole.exitStatuses) {
			t.Fatalf("chunk-split close/exit mismatch: got (%d, %v), want (%d, %v)",
				chunked.connCloses, chunked.exitStatuses, whole.connCloses, whole.exitStatuses)
		}
		if len(chunked.commands) != len(whole.commands) {
			t.Fatalf("chunk-split command count = %d, want %d", len(chunked.commands), len(whole.commands))
		}
		for i := range whole.commands {
			a, b := chunked.commands[i], whole.commands[i]
			if a.Seq != b.Seq || a.SessionID != b.SessionID || a.User != b.User ||
				a.Mode != b.Mode || a.Line != b.Line || a.Exec != b.Exec {
				t.Fatalf("cmd[%d] mismatch: chunked=%+v whole=%+v", i, a, b)
			}
			if a.Line == "" || strings.ContainsAny(a.Line, "\r\n") {
				t.Fatalf("invalid recorded shell line %q in %+v", a.Line, a)
			}
		}
	})
}
