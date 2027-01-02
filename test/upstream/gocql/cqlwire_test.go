package gocql_test

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"io"
	"net"
	"sync"

	"github.com/amikai/antlion/wiretest"
)

const (
	opError     = 0x00
	opStartup   = 0x01
	opReady     = 0x02
	opOptions   = 0x05
	opSupported = 0x06
	opQuery     = 0x07
	opResult    = 0x08
	opPrepare   = 0x09
	opExecute   = 0x0A
	opRegister  = 0x0B
	opBatch     = 0x0D

	resultKindVoid     = 0x0001
	resultKindRows     = 0x0002
	resultKindPrepared = 0x0004

	flagGlobalTableSpec = 0x0001
	flagMetaDataChanged = 0x0008

	errCodeServer     = 0x0000
	errCodeUnprepared = 0x2500
	typeInt           = 0x0009
	typeVarchar       = 0x000D
)

type hostDialer struct {
	host *wiretest.Host
}

func (d hostDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	return d.host.DialContext(ctx, network, addr)
}

func appendString(b []byte, s string) []byte {
	b = binary.BigEndian.AppendUint16(b, uint16(len(s)))
	return append(b, s...)
}

func appendShortBytes(b []byte, p []byte) []byte {
	b = binary.BigEndian.AppendUint16(b, uint16(len(p)))
	return append(b, p...)
}

func appendInt(b []byte, v int32) []byte {
	return binary.BigEndian.AppendUint32(b, uint32(v))
}

func appendShort(b []byte, v uint16) []byte {
	return binary.BigEndian.AppendUint16(b, v)
}

func appendBytes(b []byte, p []byte) []byte {
	b = appendInt(b, int32(len(p)))
	return append(b, p...)
}

func appendStringMultiMap(b []byte, m map[string][]string) []byte {
	b = appendShort(b, uint16(len(m)))
	for k, vals := range m {
		b = appendString(b, k)
		b = appendShort(b, uint16(len(vals)))
		for _, v := range vals {
			b = appendString(b, v)
		}
	}
	return b
}

func crc24(buf []byte) uint32 {
	const (
		initVal = 0x875060
		poly    = 0x1974F0B
	)
	crc := initVal
	for _, b := range buf {
		crc ^= int(b) << 16
		for range 8 {
			crc <<= 1
			if crc&0x1000000 != 0 {
				crc ^= poly
			}
		}
	}
	return uint32(crc)
}

func crc32CQL(buf []byte) uint32 {
	c := crc32.NewIEEE()
	_, _ = c.Write([]byte{0xfa, 0x2d, 0x55, 0xca})
	_, _ = c.Write(buf)
	return c.Sum32()
}

func buildLegacyFrame(version, op byte, stream int16, body []byte) []byte {
	out := make([]byte, 0, 9+len(body))
	out = append(out, version, 0x00)
	out = binary.BigEndian.AppendUint16(out, uint16(stream))
	out = append(out, op)
	out = binary.BigEndian.AppendUint32(out, uint32(len(body)))
	return append(out, body...)
}

func wrapV5Segment(payload []byte) []byte {
	hdrVal := uint32(len(payload)) | (1 << 17)
	hdr := []byte{byte(hdrVal), byte(hdrVal >> 8), byte(hdrVal >> 16)}
	hcrc := crc24(hdr)
	out := make([]byte, 0, 6+len(payload)+4)
	out = append(out, hdr...)
	out = append(out, byte(hcrc), byte(hcrc>>8), byte(hcrc>>16))
	out = append(out, payload...)
	out = binary.LittleEndian.AppendUint32(out, crc32CQL(payload))
	return out
}

func readV4Frame(r io.Reader) (op byte, stream int16, body []byte, err error) {
	var hdr [9]byte
	if _, err = io.ReadFull(r, hdr[:]); err != nil {
		return 0, 0, nil, err
	}
	stream = int16(binary.BigEndian.Uint16(hdr[2:4]))
	op = hdr[4]
	length := binary.BigEndian.Uint32(hdr[5:9])
	body = make([]byte, length)
	if _, err = io.ReadFull(r, body); err != nil {
		return 0, 0, nil, err
	}
	return op, stream, body, nil
}

func readV5Frame(r io.Reader, modern bool) (op byte, stream int16, body []byte, err error) {
	if !modern {
		return readV4Frame(r)
	}
	var shdr [6]byte
	if _, err = io.ReadFull(r, shdr[:]); err != nil {
		return 0, 0, nil, err
	}
	plen := int(uint32(shdr[0])|uint32(shdr[1])<<8|uint32(shdr[2])<<16) & 0x1ffff
	payload := make([]byte, plen)
	if _, err = io.ReadFull(r, payload); err != nil {
		return 0, 0, nil, err
	}
	var scrc [4]byte
	if _, err = io.ReadFull(r, scrc[:]); err != nil {
		return 0, 0, nil, err
	}
	stream = int16(binary.BigEndian.Uint16(payload[2:4]))
	op = payload[4]
	length := binary.BigEndian.Uint32(payload[5:9])
	body = payload[9 : 9+length]
	return op, stream, body, nil
}

func writeV4Frame(w io.Writer, mu *sync.Mutex, op byte, stream int16, body []byte) error {
	f := buildLegacyFrame(0x84, op, stream, body)
	mu.Lock()
	defer mu.Unlock()
	_, err := w.Write(f)
	return err
}

func writeV5Frame(w io.Writer, mu *sync.Mutex, modern bool, op byte, stream int16, body []byte) error {
	f := buildLegacyFrame(0x85, op, stream, body)
	if modern {
		f = wrapV5Segment(f)
	}
	mu.Lock()
	defer mu.Unlock()
	_, err := w.Write(f)
	return err
}

func systemLocalRows() []byte {
	var b []byte
	b = appendInt(b, resultKindRows)
	b = appendInt(b, flagGlobalTableSpec)
	b = appendInt(b, 1)
	b = appendString(b, "system")
	b = appendString(b, "local")
	b = appendString(b, "rack")
	b = appendShort(b, typeVarchar)
	b = appendInt(b, 1)
	b = appendBytes(b, []byte("rack1"))
	return b
}

func emptyRows() []byte {
	var b []byte
	b = appendInt(b, resultKindRows)
	b = appendInt(b, 0)
	b = appendInt(b, 0)
	b = appendInt(b, 0)
	return b
}

func preparedResult(id, metaID []byte) []byte {
	var b []byte
	b = appendInt(b, resultKindPrepared)
	b = appendShortBytes(b, id)
	b = appendShortBytes(b, metaID)
	// Request metadata: 0 cols, 0 pk cols.
	b = appendInt(b, 0)
	b = appendInt(b, 0)
	b = appendInt(b, 0)
	// Result metadata: 1 int col "v".
	b = appendInt(b, flagGlobalTableSpec)
	b = appendInt(b, 1)
	b = appendString(b, "ks")
	b = appendString(b, "t")
	b = appendString(b, "v")
	b = appendShort(b, typeInt)
	return b
}

func preparedInsert() []byte {
	var b []byte
	b = appendInt(b, resultKindPrepared)
	b = appendShortBytes(b, []byte{1, 2, 3, 4})
	// Request metadata: 1 int column, 1 pk column.
	b = appendInt(b, flagGlobalTableSpec)
	b = appendInt(b, 1)
	b = appendInt(b, 1)
	b = appendShort(b, 0)
	b = appendString(b, "ks")
	b = appendString(b, "t")
	b = appendString(b, "id")
	b = appendShort(b, typeInt)
	// Result metadata: 0 cols.
	b = appendInt(b, 0)
	b = appendInt(b, 0)
	return b
}

func rowsResult(val int32, newMetaID []byte) []byte {
	var b []byte
	b = appendInt(b, resultKindRows)
	flags := int32(flagGlobalTableSpec)
	if newMetaID != nil {
		flags |= flagMetaDataChanged
	}
	b = appendInt(b, flags)
	b = appendInt(b, 1)
	if newMetaID != nil {
		b = appendShortBytes(b, newMetaID)
	}
	b = appendString(b, "ks")
	b = appendString(b, "t")
	b = appendString(b, "v")
	b = appendShort(b, typeInt)
	b = appendInt(b, 1)
	var vbuf [4]byte
	binary.BigEndian.PutUint32(vbuf[:], uint32(val))
	b = appendBytes(b, vbuf[:])
	return b
}

func unpreparedError(id []byte) []byte {
	var b []byte
	b = appendInt(b, errCodeUnprepared)
	b = appendString(b, "Prepared query with ID not found")
	b = appendShortBytes(b, id)
	return b
}
