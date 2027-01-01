package amqp_test

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
)

const (
	goamqpFrameTypeAMQP byte = 0x00
	goamqpFrameTypeSASL byte = 0x01

	goamqpDescOpen           byte = 0x10
	goamqpDescBegin          byte = 0x11
	goamqpDescAttach         byte = 0x12
	goamqpDescFlow           byte = 0x13
	goamqpDescTransfer       byte = 0x14
	goamqpDescDisposition    byte = 0x15
	goamqpDescDetach         byte = 0x16
	goamqpDescEnd            byte = 0x17
	goamqpDescClose          byte = 0x18
	goamqpDescAccepted       byte = 0x24
	goamqpDescTarget         byte = 0x29
	goamqpDescSASLMechanisms byte = 0x40
	goamqpDescSASLOutcome    byte = 0x44
)

var (
	goamqpProtoHeader     = []byte{'A', 'M', 'Q', 'P', 0x00, 0x01, 0x00, 0x00}
	goamqpSASLProtoHeader = []byte{'A', 'M', 'Q', 'P', 0x03, 0x01, 0x00, 0x00}
)

func goamqpEncNull() []byte { return []byte{0x40} }
func goamqpEncBool(v bool) []byte {
	if v {
		return []byte{0x41}
	}
	return []byte{0x42}
}
func goamqpEncUbyte(v byte) []byte { return []byte{0x50, v} }
func goamqpEncUshort(v uint16) []byte {
	return []byte{0x60, byte(v >> 8), byte(v)}
}
func goamqpEncUint(v uint32) []byte {
	if v == 0 {
		return []byte{0x43}
	}
	if v <= 0xff {
		return []byte{0x52, byte(v)}
	}
	b := []byte{0x70, 0, 0, 0, 0}
	binary.BigEndian.PutUint32(b[1:], v)
	return b
}
func goamqpEncStr(s string) []byte {
	if len(s) > 255 {
		panic("str too long")
	}
	out := make([]byte, 2+len(s))
	out[0] = 0xa1
	out[1] = byte(len(s))
	copy(out[2:], s)
	return out
}
func goamqpEncSymArray1(s string) []byte {
	out := make([]byte, 0, 5+len(s))
	out = append(out, 0xe0, byte(3+len(s)), 1, 0xa3, byte(len(s)))
	out = append(out, s...)
	return out
}
func goamqpEncList(fields ...[]byte) []byte {
	if len(fields) == 0 {
		return []byte{0x45}
	}
	var payload []byte
	for _, f := range fields {
		payload = append(payload, f...)
	}
	if len(payload)+1 <= 255 {
		out := make([]byte, 0, 3+len(payload))
		out = append(out, 0xc0, byte(len(payload)+1), byte(len(fields)))
		out = append(out, payload...)
		return out
	}
	out := make([]byte, 9, 9+len(payload))
	out[0] = 0xd0
	binary.BigEndian.PutUint32(out[1:5], uint32(len(payload)+4))
	binary.BigEndian.PutUint32(out[5:9], uint32(len(fields)))
	out = append(out, payload...)
	return out
}
func goamqpEncDescribed(code byte, fields ...[]byte) []byte {
	out := []byte{0x00, 0x53, code}
	return append(out, goamqpEncList(fields...)...)
}
func goamqpEncFrame(frameType byte, channel uint16, body []byte) []byte {
	size := uint32(8 + len(body))
	out := make([]byte, 8+len(body))
	binary.BigEndian.PutUint32(out[0:4], size)
	out[4] = 2
	out[5] = frameType
	binary.BigEndian.PutUint16(out[6:8], channel)
	copy(out[8:], body)
	return out
}

func goamqpFrameOpen(containerID string, maxFrameSize uint32, channelMax uint16, idleTimeoutMS uint32) []byte {
	return goamqpEncFrame(goamqpFrameTypeAMQP, 0, goamqpEncDescribed(goamqpDescOpen,
		goamqpEncStr(containerID),
		goamqpEncNull(),
		goamqpEncUint(maxFrameSize),
		goamqpEncUshort(channelMax),
		goamqpEncUint(idleTimeoutMS),
	))
}

func goamqpFrameBegin(channel, remoteChannel uint16, nextOutgoingID, incomingWindow, outgoingWindow uint32) []byte {
	return goamqpEncFrame(goamqpFrameTypeAMQP, channel, goamqpEncDescribed(goamqpDescBegin,
		goamqpEncUshort(remoteChannel),
		goamqpEncUint(nextOutgoingID),
		goamqpEncUint(incomingWindow),
		goamqpEncUint(outgoingWindow),
	))
}

func goamqpFrameAttachServerReceiver(channel uint16, name string, handle uint32, addr string) []byte {
	return goamqpEncFrame(goamqpFrameTypeAMQP, channel, goamqpEncDescribed(goamqpDescAttach,
		goamqpEncStr(name),
		goamqpEncUint(handle),
		goamqpEncBool(true),
		goamqpEncNull(),
		goamqpEncNull(),
		goamqpEncNull(),
		goamqpEncDescribed(goamqpDescTarget, goamqpEncStr(addr)),
	))
}

func goamqpFrameFlow(channel uint16, nextIncomingID, incomingWindow, nextOutgoingID, outgoingWindow, handle, deliveryCount, linkCredit uint32, echo bool) []byte {
	return goamqpEncFrame(goamqpFrameTypeAMQP, channel, goamqpEncDescribed(goamqpDescFlow,
		goamqpEncUint(nextIncomingID),
		goamqpEncUint(incomingWindow),
		goamqpEncUint(nextOutgoingID),
		goamqpEncUint(outgoingWindow),
		goamqpEncUint(handle),
		goamqpEncUint(deliveryCount),
		goamqpEncUint(linkCredit),
		goamqpEncNull(),
		goamqpEncBool(false),
		goamqpEncBool(echo),
	))
}

func goamqpFrameDisposition(channel uint16, roleIsReceiver bool, first uint32, settled bool) []byte {
	return goamqpEncFrame(goamqpFrameTypeAMQP, channel, goamqpEncDescribed(goamqpDescDisposition,
		goamqpEncBool(roleIsReceiver),
		goamqpEncUint(first),
		goamqpEncNull(),
		goamqpEncBool(settled),
		goamqpEncDescribed(goamqpDescAccepted),
	))
}

func goamqpFrameDetach(channel uint16, handle uint32, closed bool) []byte {
	return goamqpEncFrame(goamqpFrameTypeAMQP, channel, goamqpEncDescribed(goamqpDescDetach,
		goamqpEncUint(handle),
		goamqpEncBool(closed),
	))
}

func goamqpFrameEnd(channel uint16) []byte {
	return goamqpEncFrame(goamqpFrameTypeAMQP, channel, goamqpEncDescribed(goamqpDescEnd))
}

func goamqpFrameClose() []byte {
	return goamqpEncFrame(goamqpFrameTypeAMQP, 0, goamqpEncDescribed(goamqpDescClose))
}

func goamqpFrameSASLMechanisms(mech string) []byte {
	return goamqpEncFrame(goamqpFrameTypeSASL, 0, goamqpEncDescribed(goamqpDescSASLMechanisms, goamqpEncSymArray1(mech)))
}

func goamqpFrameSASLOutcomeOK() []byte {
	return goamqpEncFrame(goamqpFrameTypeSASL, 0, goamqpEncDescribed(goamqpDescSASLOutcome, goamqpEncUbyte(0)))
}

type goamqpRawFrame struct {
	channel uint16
	desc    byte
	fields  []any
}

func goamqpReadProtoHeader(r io.Reader) ([]byte, error) {
	buf := make([]byte, 8)
	_, err := io.ReadFull(r, buf)
	return buf, err
}

func goamqpReadRawFrame(r io.Reader) (goamqpRawFrame, error) {
	var hdr [8]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return goamqpRawFrame{}, err
	}
	size := binary.BigEndian.Uint32(hdr[0:4])
	if size < 8 {
		return goamqpRawFrame{}, fmt.Errorf("bad frame size %d", size)
	}
	body := make([]byte, size-8)
	if len(body) > 0 {
		if _, err := io.ReadFull(r, body); err != nil {
			return goamqpRawFrame{}, err
		}
	}
	rf := goamqpRawFrame{
		channel: binary.BigEndian.Uint16(hdr[6:8]),
	}
	if len(body) == 0 {
		return rf, nil
	}
	if len(body) < 4 || body[0] != 0x00 || body[1] != 0x53 {
		return goamqpRawFrame{}, fmt.Errorf("unexpected descriptor prefix %x", body[:min(len(body), 4)])
	}
	rf.desc = body[2]
	fields, _, err := goamqpDecodeValue(body, 3)
	if err != nil {
		return goamqpRawFrame{}, err
	}
	if list, ok := fields.([]any); ok {
		rf.fields = list
	}
	return rf, nil
}

func goamqpDecodeValue(b []byte, pos int) (any, int, error) {
	if pos >= len(b) {
		return nil, pos, io.ErrUnexpectedEOF
	}
	code := b[pos]
	pos++
	switch code {
	case 0x00:
		_, next, err := goamqpDecodeValue(b, pos)
		if err != nil {
			return nil, next, err
		}
		return goamqpDecodeValue(b, next)
	case 0x40:
		return nil, pos, nil
	case 0x41:
		return true, pos, nil
	case 0x42:
		return false, pos, nil
	case 0x43:
		return uint32(0), pos, nil
	case 0x44:
		return uint64(0), pos, nil
	case 0x45:
		return []any{}, pos, nil
	case 0x50:
		return b[pos], pos + 1, nil
	case 0x52:
		return uint32(b[pos]), pos + 1, nil
	case 0x53:
		return uint64(b[pos]), pos + 1, nil
	case 0x60:
		return binary.BigEndian.Uint16(b[pos : pos+2]), pos + 2, nil
	case 0x70:
		return binary.BigEndian.Uint32(b[pos : pos+4]), pos + 4, nil
	case 0x80:
		return binary.BigEndian.Uint64(b[pos : pos+8]), pos + 8, nil
	case 0xa0, 0xa1, 0xa3:
		n := int(b[pos])
		pos++
		return string(b[pos : pos+n]), pos + n, nil
	case 0xb0, 0xb1, 0xb3:
		n := int(binary.BigEndian.Uint32(b[pos : pos+4]))
		pos += 4
		return string(b[pos : pos+n]), pos + n, nil
	case 0xc0:
		count := int(b[pos+1])
		pos += 2
		out := make([]any, 0, count)
		for range count {
			v, next, err := goamqpDecodeValue(b, pos)
			if err != nil {
				return nil, next, err
			}
			out = append(out, v)
			pos = next
		}
		return out, pos, nil
	case 0xd0:
		count := int(binary.BigEndian.Uint32(b[pos+4 : pos+8]))
		pos += 8
		out := make([]any, 0, count)
		for range count {
			v, next, err := goamqpDecodeValue(b, pos)
			if err != nil {
				return nil, next, err
			}
			out = append(out, v)
			pos = next
		}
		return out, pos, nil
	case 0xc1:
		size := int(b[pos])
		return nil, pos + 1 + size, nil
	case 0xd1:
		size := int(binary.BigEndian.Uint32(b[pos : pos+4]))
		return nil, pos + 4 + size, nil
	case 0xe0:
		size := int(b[pos])
		return nil, pos + 1 + size, nil
	case 0xf0:
		size := int(binary.BigEndian.Uint32(b[pos : pos+4]))
		return nil, pos + 4 + size, nil
	default:
		return nil, pos, fmt.Errorf("unsupported AMQP type code 0x%02x at %d", code, pos-1)
	}
}

func goamqpWriteAll(c net.Conn, data []byte) error {
	_, err := c.Write(data)
	return err
}

func goamqpMustField[T any](f []any, i int) T {
	var zero T
	if i >= len(f) || f[i] == nil {
		return zero
	}
	return f[i].(T)
}
