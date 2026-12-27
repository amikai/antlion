package dnstest

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/amikai/testkit/internal/nettest"
)

const (
	udpReadBufferSize = 65535
	tcpReadWindow     = 4096
)

func responseDelay(serverDelay, exDelay time.Duration) time.Duration {
	return nettest.ResponseDelay(serverDelay, exDelay)
}

func readTCPFrame(r io.Reader) ([]byte, error) {
	var lenBuf [2]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return nil, err
	}
	n := int(binary.BigEndian.Uint16(lenBuf[:]))
	if n == 0 {
		return nil, ErrTruncatedPacket
	}
	if n <= tcpReadWindow {
		msg := make([]byte, n)
		if _, err := io.ReadFull(r, msg); err != nil {
			if errors.Is(err, io.EOF) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		return msg, nil
	}
	var msg []byte
	chunk := make([]byte, tcpReadWindow)
	for rem := n; rem > 0; {
		step := min(rem, tcpReadWindow)
		if _, err := io.ReadFull(r, chunk[:step]); err != nil {
			if errors.Is(err, io.EOF) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		msg = append(msg, chunk[:step]...)
		rem -= step
	}
	return msg, nil
}

func writeTCPFrame(w io.Writer, wire []byte) error {
	if len(wire) > 0xFFFF {
		return fmt.Errorf("dnstest: TCP DNS message length %d exceeds 65535", len(wire))
	}
	frame := make([]byte, 2+len(wire))
	binary.BigEndian.PutUint16(frame[0:2], uint16(len(wire)))
	copy(frame[2:], wire)
	n, err := w.Write(frame)
	if err != nil {
		return err
	}
	if n != len(frame) {
		return io.ErrShortWrite
	}
	return nil
}
