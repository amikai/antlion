//go:build nosqlite3

package dqlite_test

import (
	"encoding/binary"
	"io"
	"net"
	"sync"
	"sync/atomic"
)

const (
	reqLeader    uint8 = 0
	reqClient    uint8 = 1
	reqOpen      uint8 = 3
	reqExecSQL   uint8 = 8
	reqQuerySQL  uint8 = 9
	reqInterrupt uint8 = 10

	resFailure uint8 = 0
	resNode    uint8 = 1
	resWelcome uint8 = 2
	resDb      uint8 = 4
	resResult  uint8 = 6
	resRows    uint8 = 7
	resEmpty   uint8 = 8

	dqliteInteger  uint8 = 1
	rowsPartMarker byte  = 0xEE
	rowsDoneMarker byte  = 0xFF
)

type wireMsg struct {
	mtype uint8
	body  []byte
}

func readVersion(r io.Reader) error {
	var buf [8]byte
	_, err := io.ReadFull(r, buf[:])
	return err
}

func readMsg(r io.Reader) (wireMsg, error) {
	var hdr [8]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return wireMsg{}, err
	}
	words := binary.LittleEndian.Uint32(hdr[0:4])
	m := wireMsg{
		mtype: hdr[4],
		body:  make([]byte, int(words)*8),
	}
	if _, err := io.ReadFull(r, m.body); err != nil {
		return wireMsg{}, err
	}
	return m, nil
}

func writeMsg(w io.Writer, mtype uint8, body []byte) error {
	if len(body)%8 != 0 {
		panic("unaligned body")
	}
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(body)/8))
	hdr[4] = mtype
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(body)
	return err
}

func appendUint64(b []byte, v uint64) []byte {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], v)
	return append(b, buf[:]...)
}

func appendString(b []byte, s string) []byte {
	b = append(b, s...)
	b = append(b, 0)
	if rem := (len(s) + 1) % 8; rem != 0 {
		b = append(b, make([]byte, 8-rem)...)
	}
	return b
}

func encodeNode(id uint64, addr string) []byte {
	return appendString(appendUint64(nil, id), addr)
}

func encodeResult(lastID, affected uint64) []byte {
	return appendUint64(appendUint64(nil, lastID), affected)
}

func encodeFailure(code uint64, msg string) []byte {
	return appendString(appendUint64(nil, code), msg)
}

func encodeSingleIntRowBatch(col string, val int64, more bool) []byte {
	var b []byte
	b = appendUint64(b, 1)
	b = appendString(b, col)
	slot := make([]byte, 8)
	slot[0] = dqliteInteger
	b = append(b, slot...)
	b = appendUint64(b, uint64(val))
	marker := make([]byte, 8)
	mark := rowsDoneMarker
	if more {
		mark = rowsPartMarker
	}
	for i := range marker {
		marker[i] = mark
	}
	b = append(b, marker...)
	return b
}

type fakeNode struct {
	id   uint64
	addr string
	ln   net.Listener

	mu          sync.Mutex
	stallBatch2 bool
	onExec      func() (dropAfterCommit bool)
	execCount   atomic.Int64
	conns       []net.Conn
	closed      bool
	wg          sync.WaitGroup
}

func startFakeNode(id uint64, addr string, ln net.Listener) *fakeNode {
	n := &fakeNode{id: id, addr: addr, ln: ln}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			n.mu.Lock()
			if n.closed {
				n.mu.Unlock()
				_ = c.Close()
				return
			}
			n.conns = append(n.conns, c)
			n.mu.Unlock()

			n.wg.Add(1)
			go func(conn net.Conn) {
				defer n.wg.Done()
				defer conn.Close()
				n.serve(conn)
			}(c)
		}
	}()
	return n
}

func (n *fakeNode) Close() {
	n.mu.Lock()
	n.closed = true
	conns := append([]net.Conn(nil), n.conns...)
	n.mu.Unlock()
	_ = n.ln.Close()
	for _, c := range conns {
		_ = c.Close()
	}
	n.wg.Wait()
}

func (n *fakeNode) serve(conn net.Conn) {
	if err := readVersion(conn); err != nil {
		return
	}
	for {
		msg, err := readMsg(conn)
		if err != nil {
			return
		}
		n.mu.Lock()
		stallBatch2 := n.stallBatch2
		onExec := n.onExec
		n.mu.Unlock()

		switch msg.mtype {
		case reqLeader:
			if err := writeMsg(conn, resNode, encodeNode(n.id, n.addr)); err != nil {
				return
			}
		case reqClient:
			if err := writeMsg(conn, resWelcome, appendUint64(nil, 15000)); err != nil {
				return
			}
		case reqOpen:
			var b [8]byte
			binary.LittleEndian.PutUint32(b[0:4], 1)
			if err := writeMsg(conn, resDb, b[:]); err != nil {
				return
			}
		case reqExecSQL:
			var dropAfter bool
			if onExec != nil {
				dropAfter = onExec()
			}
			id := uint64(n.execCount.Add(1))
			if dropAfter {
				return
			}
			if err := writeMsg(conn, resResult, encodeResult(id, 1)); err != nil {
				return
			}
		case reqQuerySQL:
			if err := writeMsg(conn, resRows, encodeSingleIntRowBatch("n", 1, true)); err != nil {
				return
			}
			if stallBatch2 {
				var sink [64]byte
				for {
					if _, err := conn.Read(sink[:]); err != nil {
						return
					}
				}
			}
			if err := writeMsg(conn, resRows, encodeSingleIntRowBatch("n", 2, false)); err != nil {
				return
			}
		case reqInterrupt:
			if err := writeMsg(conn, resEmpty, appendUint64(nil, 0)); err != nil {
				return
			}
		default:
			if err := writeMsg(conn, resFailure, encodeFailure(1, "unsupported")); err != nil {
				return
			}
		}
	}
}
