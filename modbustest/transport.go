package modbustest

import (
	"bytes"
	"errors"
	"fmt"
	"io"
)

const modbusReadWindow = 4096

func writeAll(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

// ReadFrame reads a single MBAP-framed Modbus TCP message from r, enforcing
// maxPDU (defaulting to [MaxPDULength] when <= 0) and reading oversized custom
// payloads in 4 KiB windows so truncated headers cannot trigger upfront
// allocation spikes.
//
// When r hits a clean EOF before reading any byte of the next frame, ReadFrame
// returns [io.EOF]. Any partial frame or invalid MBAP header returns a framing
// error ([ErrTruncatedFrame], [ErrInvalidProtocolID], [ErrInvalidLength], or
// [ErrFrameTooLarge]). A read error other than EOF is returned as is before the
// first byte of a frame, and wrapped with [ErrTruncatedFrame] after it.
func ReadFrame(r io.Reader, maxPDU int) (Frame, []byte, error) {
	if maxPDU <= 0 {
		maxPDU = MaxPDULength
	}
	if maxPDU > 65534 {
		maxPDU = 65534
	}

	var hdrBuf [MBAPHeaderLength]byte
	n, err := io.ReadFull(r, hdrBuf[:])
	if err != nil {
		if n == 0 && errors.Is(err, io.EOF) {
			return Frame{}, nil, io.EOF
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return Frame{}, nil, ErrTruncatedFrame
		}
		if n > 0 {
			err = fmt.Errorf("%w: %w", ErrTruncatedFrame, err)
		}
		return Frame{}, nil, err
	}

	hdr, err := ParseMBAPHeader(hdrBuf[:])
	if err != nil {
		return Frame{}, nil, err
	}
	pduLen := int(hdr.Length) - 1
	if pduLen > maxPDU {
		return Frame{}, nil, fmt.Errorf("%w: PDU %d > %d", ErrFrameTooLarge, pduLen, maxPDU)
	}

	if pduLen <= modbusReadWindow {
		wire := make([]byte, MBAPHeaderLength+pduLen)
		copy(wire[:MBAPHeaderLength], hdrBuf[:])
		if _, err := io.ReadFull(r, wire[MBAPHeaderLength:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return Frame{}, nil, ErrTruncatedFrame
			}
			return Frame{}, nil, fmt.Errorf("%w: %w", ErrTruncatedFrame, err)
		}
		return Frame{
			Header:   hdr,
			Function: FunctionCode(wire[MBAPHeaderLength]),
			Data:     bytes.Clone(wire[MBAPHeaderLength+1:]),
		}, wire, nil
	}

	wire := make([]byte, MBAPHeaderLength, modbusReadWindow)
	copy(wire, hdrBuf[:])
	for rem := pduLen; rem > 0; {
		avail := cap(wire) - len(wire)
		if avail == 0 {
			nextCap := min(MBAPHeaderLength+pduLen, cap(wire)+modbusReadWindow)
			grown := make([]byte, len(wire), nextCap)
			copy(grown, wire)
			wire = grown
			avail = cap(wire) - len(wire)
		}
		step := min(rem, avail)
		start := len(wire)
		wire = wire[:start+step]
		if _, err := io.ReadFull(r, wire[start:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return Frame{}, nil, ErrTruncatedFrame
			}
			return Frame{}, nil, fmt.Errorf("%w: %w", ErrTruncatedFrame, err)
		}
		rem -= step
	}
	return Frame{
		Header:   hdr,
		Function: FunctionCode(wire[MBAPHeaderLength]),
		Data:     bytes.Clone(wire[MBAPHeaderLength+1:]),
	}, wire, nil
}
