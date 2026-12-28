package snmptest

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net"
	"strconv"
)

const readBufferSize = 65536

// ErrClosed is returned by [TrapReceiver.WaitFor] and [Agent.WaitForRequest]
// when the server is closed before a matching packet arrives. The returned
// error also matches [net.ErrClosed].
var ErrClosed = errors.New("snmptest: server closed")

func newUSMProcessor() *usmProcessor {
	var seed [8]byte
	if _, err := rand.Read(seed[:]); err == nil {
		return newUSMProcessorWithSeed(binary.BigEndian.Uint64(seed[:]))
	}
	return newUSMProcessorWithSeed(1)
}

func splitHost(addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return ""
	}
	return host
}

func splitPort(addr string) uint16 {
	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return 0
	}
	p, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil {
		return 0
	}
	return uint16(p)
}
