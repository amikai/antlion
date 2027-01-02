package tacacstest

import (
	"errors"
	"fmt"
	"io"
	"math"
)

const tacacsReadWindow = 4096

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

const maxConsecutiveEmptyReads = 100

// readExact fills buf from r, returning any error that stopped the read early
// in readErr, or any error returned alongside the final byte(s) that filled
// buf in pendingErr so callers expecting additional frame bytes do not lose
// transport errors returned on a window boundary.
func readExact(r io.Reader, buf []byte) (n int, readErr, pendingErr error) {
	emptyReads := 0
	for n < len(buf) {
		k, err := r.Read(buf[n:])
		if k < 0 || k > len(buf)-n {
			return n, fmt.Errorf("tacacstest: invalid read count %d", k), nil
		}
		n += k
		if err != nil {
			if n == len(buf) {
				return n, nil, err
			}
			return n, err, nil
		}
		if k == 0 {
			emptyReads++
			if emptyReads >= maxConsecutiveEmptyReads {
				return n, io.ErrNoProgress, nil
			}
		} else {
			emptyReads = 0
		}
	}
	return n, nil, nil
}

func wrapBodyReadErr(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return ErrTruncatedPacket
	}
	return fmt.Errorf("%w: %w", ErrTruncatedPacket, err)
}

// ReadPacketFrame reads a single TACACS+ header and body from r, validating
// major version and packet type immediately after the 12-byte header, enforcing
// maxBody (a zero maxBody defaults to [MaxBodyLength], 65535), and reading
// large bodies in 4 KiB windows so truncated oversized headers cannot trigger
// upfront allocation spikes. It returns the parsed header and the complete wire
// frame. The obfuscated body is frame[HeaderLength:].
//
// When r hits a clean EOF before reading any byte of the frame, ReadPacketFrame
// returns [io.EOF]. A read error other than EOF is returned as is before the
// first byte of a frame, and wrapped with [ErrTruncatedPacket] after it.
func ReadPacketFrame(r io.Reader, maxBody uint32) (hdr Header, frame []byte, err error) {
	if maxBody == 0 {
		maxBody = MaxBodyLength
	}
	var hdrBuf [HeaderLength]byte
	n, readErr, pendingErr := readExact(r, hdrBuf[:])
	if readErr != nil {
		if n == 0 && errors.Is(readErr, io.EOF) {
			return Header{}, nil, io.EOF
		}
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			return Header{}, nil, ErrTruncatedPacket
		}
		if n > 0 {
			readErr = fmt.Errorf("%w: %w", ErrTruncatedPacket, readErr)
		}
		return Header{}, nil, readErr
	}
	hdr, err = ParseHeader(hdrBuf[:])
	if err != nil {
		return Header{}, nil, err
	}
	limit := min(uint64(maxBody), uint64(math.MaxInt-HeaderLength))
	if uint64(hdr.Length) > limit {
		return Header{}, nil, fmt.Errorf("%w: %d > %d", ErrBodyTooLarge, hdr.Length, limit)
	}

	bodyLen := int(hdr.Length)
	if bodyLen > 0 && pendingErr != nil {
		return Header{}, nil, wrapBodyReadErr(pendingErr)
	}
	if bodyLen <= tacacsReadWindow {
		wire := make([]byte, HeaderLength+bodyLen)
		copy(wire[:HeaderLength], hdrBuf[:])
		body := wire[HeaderLength:]
		if bodyLen > 0 {
			if _, readErr, _ := readExact(r, body); readErr != nil {
				return Header{}, nil, wrapBodyReadErr(readErr)
			}
		}
		return hdr, wire, nil
	}

	wire := make([]byte, HeaderLength, tacacsReadWindow)
	copy(wire, hdrBuf[:])
	for rem := bodyLen; rem > 0; {
		avail := cap(wire) - len(wire)
		if avail == 0 {
			nextCap := min(HeaderLength+bodyLen, cap(wire)+tacacsReadWindow)
			grown := make([]byte, len(wire), nextCap)
			copy(grown, wire)
			wire = grown
			avail = cap(wire) - len(wire)
		}
		step := min(rem, avail)
		start := len(wire)
		wire = wire[:start+step]
		_, readErr, winPendingErr := readExact(r, wire[start:])
		if readErr != nil {
			return Header{}, nil, wrapBodyReadErr(readErr)
		}
		rem -= step
		if rem > 0 && winPendingErr != nil {
			return Header{}, nil, wrapBodyReadErr(winPendingErr)
		}
	}
	return hdr, wire, nil
}
