package neo4j_test

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Minimal PackStream v1 encoder/decoder sufficient for Bolt 5.4 messages.

const (
	tagHello    byte = 0x01
	tagGoodbye  byte = 0x02
	tagReset    byte = 0x0F
	tagRun      byte = 0x10
	tagBegin    byte = 0x11
	tagCommit   byte = 0x12
	tagRollback byte = 0x13
	tagDiscard  byte = 0x2F
	tagPull     byte = 0x3F
	tagLogon    byte = 0x6A
	tagLogoff   byte = 0x6B
	tagRoute    byte = 0x66
	tagTele     byte = 0x54

	tagSuccess byte = 0x70
	tagRecord  byte = 0x71
	tagIgnored byte = 0x7E
	tagFailure byte = 0x7F
)

type psBuf struct {
	b []byte
}

func (p *psBuf) structHdr(tag byte, n int) {
	p.b = append(p.b, byte(0xB0|n), tag)
}

func (p *psBuf) nilVal() { p.b = append(p.b, 0xC0) }

func (p *psBuf) boolVal(v bool) {
	if v {
		p.b = append(p.b, 0xC3)
	} else {
		p.b = append(p.b, 0xC2)
	}
}

func (p *psBuf) intVal(v int64) {
	switch {
	case v >= -16 && v <= 127:
		p.b = append(p.b, byte(v))
	case v >= -128 && v <= 127:
		p.b = append(p.b, 0xC8, byte(v))
	case v >= -32768 && v <= 32767:
		p.b = append(p.b, 0xC9, byte(v>>8), byte(v))
	case v >= -2147483648 && v <= 2147483647:
		var tmp [4]byte
		binary.BigEndian.PutUint32(tmp[:], uint32(v))
		p.b = append(p.b, 0xCA)
		p.b = append(p.b, tmp[:]...)
	default:
		var tmp [8]byte
		binary.BigEndian.PutUint64(tmp[:], uint64(v))
		p.b = append(p.b, 0xCB)
		p.b = append(p.b, tmp[:]...)
	}
}

func (p *psBuf) strVal(s string) {
	n := len(s)
	switch {
	case n <= 15:
		p.b = append(p.b, byte(0x80|n))
	case n <= 255:
		p.b = append(p.b, 0xD0, byte(n))
	case n <= 65535:
		p.b = append(p.b, 0xD1, byte(n>>8), byte(n))
	default:
		var tmp [4]byte
		binary.BigEndian.PutUint32(tmp[:], uint32(n))
		p.b = append(p.b, 0xD2)
		p.b = append(p.b, tmp[:]...)
	}
	p.b = append(p.b, s...)
}

func (p *psBuf) listHdr(n int) {
	switch {
	case n <= 15:
		p.b = append(p.b, byte(0x90|n))
	case n <= 255:
		p.b = append(p.b, 0xD4, byte(n))
	default:
		p.b = append(p.b, 0xD5, byte(n>>8), byte(n))
	}
}

func (p *psBuf) mapHdr(n int) {
	switch {
	case n <= 15:
		p.b = append(p.b, byte(0xA0|n))
	case n <= 255:
		p.b = append(p.b, 0xD8, byte(n))
	default:
		p.b = append(p.b, 0xD9, byte(n>>8), byte(n))
	}
}

func (p *psBuf) anyVal(v any) {
	switch x := v.(type) {
	case nil:
		p.nilVal()
	case bool:
		p.boolVal(x)
	case int:
		p.intVal(int64(x))
	case int64:
		p.intVal(x)
	case string:
		p.strVal(x)
	case []string:
		p.listHdr(len(x))
		for _, s := range x {
			p.strVal(s)
		}
	case []any:
		p.listHdr(len(x))
		for _, item := range x {
			p.anyVal(item)
		}
	case map[string]any:
		p.mapHdr(len(x))
		for k, item := range x {
			p.strVal(k)
			p.anyVal(item)
		}
	default:
		panic(fmt.Sprintf("unsupported packstream value: %T", v))
	}
}

type psDec struct {
	b   []byte
	pos int
}

func (d *psDec) byte() (byte, error) {
	if d.pos >= len(d.b) {
		return 0, io.ErrUnexpectedEOF
	}
	v := d.b[d.pos]
	d.pos++
	return v, nil
}

func (d *psDec) readN(n int) ([]byte, error) {
	if d.pos+n > len(d.b) {
		return nil, io.ErrUnexpectedEOF
	}
	s := d.b[d.pos : d.pos+n]
	d.pos += n
	return s, nil
}

func (d *psDec) any() (any, error) {
	m, err := d.byte()
	if err != nil {
		return nil, err
	}
	switch {
	case m == 0xC0:
		return nil, nil
	case m == 0xC2:
		return false, nil
	case m == 0xC3:
		return true, nil
	case m <= 0x7F:
		return int64(m), nil
	case m >= 0xF0:
		return int64(int8(m)), nil
	case m == 0xC8:
		b, err := d.readN(1)
		if err != nil {
			return nil, err
		}
		return int64(int8(b[0])), nil
	case m == 0xC9:
		b, err := d.readN(2)
		if err != nil {
			return nil, err
		}
		return int64(int16(binary.BigEndian.Uint16(b))), nil
	case m == 0xCA:
		b, err := d.readN(4)
		if err != nil {
			return nil, err
		}
		return int64(int32(binary.BigEndian.Uint32(b))), nil
	case m == 0xCB:
		b, err := d.readN(8)
		if err != nil {
			return nil, err
		}
		return int64(binary.BigEndian.Uint64(b)), nil
	case m >= 0x80 && m <= 0x8F:
		b, err := d.readN(int(m & 0x0F))
		return string(b), err
	case m == 0xD0:
		l, err := d.byte()
		if err != nil {
			return nil, err
		}
		b, err := d.readN(int(l))
		return string(b), err
	case m == 0xD1:
		lb, err := d.readN(2)
		if err != nil {
			return nil, err
		}
		b, err := d.readN(int(binary.BigEndian.Uint16(lb)))
		return string(b), err
	case m == 0xD2:
		lb, err := d.readN(4)
		if err != nil {
			return nil, err
		}
		b, err := d.readN(int(binary.BigEndian.Uint32(lb)))
		return string(b), err
	case m >= 0x90 && m <= 0x9F:
		return d.list(int(m & 0x0F))
	case m == 0xD4:
		l, err := d.byte()
		if err != nil {
			return nil, err
		}
		return d.list(int(l))
	case m == 0xD5:
		lb, err := d.readN(2)
		if err != nil {
			return nil, err
		}
		return d.list(int(binary.BigEndian.Uint16(lb)))
	case m >= 0xA0 && m <= 0xAF:
		return d.mapVal(int(m & 0x0F))
	case m == 0xD8:
		l, err := d.byte()
		if err != nil {
			return nil, err
		}
		return d.mapVal(int(l))
	case m == 0xD9:
		lb, err := d.readN(2)
		if err != nil {
			return nil, err
		}
		return d.mapVal(int(binary.BigEndian.Uint16(lb)))
	case m == 0xCC:
		l, err := d.byte()
		if err != nil {
			return nil, err
		}
		return d.readN(int(l))
	case m == 0xCD:
		lb, err := d.readN(2)
		if err != nil {
			return nil, err
		}
		return d.readN(int(binary.BigEndian.Uint16(lb)))
	default:
		return nil, fmt.Errorf("unsupported packstream marker 0x%02X", m)
	}
}

func (d *psDec) list(n int) ([]any, error) {
	out := make([]any, n)
	for i := range n {
		v, err := d.any()
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

func (d *psDec) mapVal(n int) (map[string]any, error) {
	out := make(map[string]any, n)
	for range n {
		k, err := d.any()
		if err != nil {
			return nil, err
		}
		ks, ok := k.(string)
		if !ok {
			return nil, fmt.Errorf("non-string map key %T", k)
		}
		v, err := d.any()
		if err != nil {
			return nil, err
		}
		out[ks] = v
	}
	return out, nil
}

type boltMsg struct {
	tag byte
}

func readBoltMsg(r io.Reader) (boltMsg, error) {
	var hdr [2]byte
	var buf []byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return boltMsg{}, err
		}
		sz := int(binary.BigEndian.Uint16(hdr[:]))
		if sz == 0 {
			if len(buf) > 0 {
				break
			}
			continue
		}
		chunk := make([]byte, sz)
		if _, err := io.ReadFull(r, chunk); err != nil {
			return boltMsg{}, err
		}
		buf = append(buf, chunk...)
	}
	dec := &psDec{b: buf}
	m, err := dec.byte()
	if err != nil {
		return boltMsg{}, err
	}
	if m < 0xB0 || m > 0xBF {
		return boltMsg{}, fmt.Errorf("expected struct, got 0x%02X", m)
	}
	n := int(m & 0x0F)
	tag, err := dec.byte()
	if err != nil {
		return boltMsg{}, err
	}
	for range n {
		if _, err := dec.any(); err != nil {
			return boltMsg{}, err
		}
	}
	return boltMsg{tag: tag}, nil
}

func writeBoltMsg(w io.Writer, tag byte, fields ...any) error {
	var p psBuf
	p.structHdr(tag, len(fields))
	for _, f := range fields {
		p.anyVal(f)
	}
	msg := p.b
	var out []byte
	for len(msg) > 0 {
		chunk := min(len(msg), 0xffff)
		out = append(out, byte(chunk>>8), byte(chunk))
		out = append(out, msg[:chunk]...)
		msg = msg[chunk:]
	}
	out = append(out, 0, 0)
	_, err := w.Write(out)
	return err
}

func writeSuccess(w io.Writer, meta map[string]any) error {
	return writeBoltMsg(w, tagSuccess, meta)
}

func writeIgnored(w io.Writer) error {
	return writeBoltMsg(w, tagIgnored)
}

func writeRecord(w io.Writer, vals []any) error {
	return writeBoltMsg(w, tagRecord, vals)
}

func writeFailure(w io.Writer, code, msg string) error {
	return writeBoltMsg(w, tagFailure, map[string]any{
		"code":    code,
		"message": msg,
	})
}

func doBolt54Handshake(conn net.Conn) error {
	var hs [20]byte
	if _, err := io.ReadFull(conn, hs[:]); err != nil {
		return err
	}
	if hs[0] != 0x60 || hs[1] != 0x60 || hs[2] != 0xB0 || hs[3] != 0x17 {
		return errors.New("bad bolt magic")
	}
	// Accept Bolt 5.4 (0x00, 0x00, 0x04, 0x05)
	_, err := conn.Write([]byte{0x00, 0x00, 0x04, 0x05})
	return err
}

type fakeBoltServer struct {
	ln      net.Listener
	wg      sync.WaitGroup
	connSeq atomic.Int64
	closed  atomic.Bool
	connsMu sync.Mutex
	conns   map[net.Conn]struct{}
	onConn  func(conn net.Conn, srv *fakeBoltServer)
}

func startFakeBoltServer(onConn func(net.Conn, *fakeBoltServer)) (*fakeBoltServer, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	s := &fakeBoltServer{
		ln:     ln,
		conns:  make(map[net.Conn]struct{}),
		onConn: onConn,
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.connsMu.Lock()
			if s.closed.Load() {
				s.connsMu.Unlock()
				_ = c.Close()
				return
			}
			s.conns[c] = struct{}{}
			s.connsMu.Unlock()
			s.wg.Add(1)
			go func(conn net.Conn) {
				defer s.wg.Done()
				defer func() {
					s.connsMu.Lock()
					delete(s.conns, conn)
					s.connsMu.Unlock()
					_ = conn.Close()
				}()
				s.onConn(conn, s)
			}(c)
		}
	}()
	return s, nil
}

func (s *fakeBoltServer) Addr() string {
	return s.ln.Addr().String()
}

func (s *fakeBoltServer) Close() {
	s.closed.Store(true)
	_ = s.ln.Close()
	s.connsMu.Lock()
	for c := range s.conns {
		_ = c.Close()
	}
	s.connsMu.Unlock()
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
	}
}
