package s7_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/robinson/gos7"
)

func readTPKT(conn net.Conn) ([]byte, error) {
	hdr := make([]byte, 4)
	if _, err := io.ReadFull(conn, hdr); err != nil {
		return nil, err
	}
	n := int(binary.BigEndian.Uint16(hdr[2:]))
	if n < 4 || n > 2084 {
		return nil, fmt.Errorf("bad tpkt len %d", n)
	}
	frame := make([]byte, n)
	copy(frame, hdr)
	if _, err := io.ReadFull(conn, frame[4:]); err != nil {
		return nil, err
	}
	return frame, nil
}

func makeCOTPConfirm(cr []byte) []byte {
	cc := append([]byte(nil), cr...)
	cc[5] = 0xD0
	return cc
}

func makePDUNegotiationReply(req []byte, pduLen uint16) []byte {
	rep := make([]byte, 27)
	rep[0] = 3
	binary.BigEndian.PutUint16(rep[2:], 27)
	rep[4], rep[5], rep[6] = 2, 0xF0, 0x80
	rep[7] = 0x32
	rep[8] = 0x03 // Ack_Data
	copy(rep[11:13], req[11:13])
	binary.BigEndian.PutUint16(rep[13:], 8) // param len
	binary.BigEndian.PutUint16(rep[15:], 0) // data len
	rep[17], rep[18] = 0, 0                 // error class/code
	rep[19] = 0xF0
	binary.BigEndian.PutUint16(rep[21:], 1)
	binary.BigEndian.PutUint16(rep[23:], 1)
	binary.BigEndian.PutUint16(rep[25:], pduLen)
	return rep
}

func makeS7AckDataReadReply(req []byte, itemRC byte, ts byte, wireLen uint16, payload []byte) []byte {
	total := 25 + len(payload)
	rep := make([]byte, total)
	rep[0] = 3
	binary.BigEndian.PutUint16(rep[2:], uint16(total))
	rep[4], rep[5], rep[6] = 2, 0xF0, 0x80
	rep[7] = 0x32
	rep[8] = 0x03
	copy(rep[11:13], req[11:13])
	binary.BigEndian.PutUint16(rep[13:], 2)
	binary.BigEndian.PutUint16(rep[15:], uint16(4+len(payload)))
	rep[17], rep[18] = 0, 0
	rep[19] = 0x04 // Read Var
	rep[20] = 1    // 1 item
	rep[21] = itemRC
	rep[22] = ts
	binary.BigEndian.PutUint16(rep[23:], wireLen)
	copy(rep[25:], payload)
	return rep
}

func startFakeS7Server(t *testing.T, handler func(conn net.Conn, frame []byte, reqIdx int) bool) (addr string, accepted *atomic.Int32) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	accepted = new(atomic.Int32)
	var wg sync.WaitGroup
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			wg.Add(1)
			go func(c net.Conn) {
				defer wg.Done()
				defer func() { _ = c.Close() }()
				for i := 0; ; i++ {
					frame, err := readTPKT(c)
					if err != nil {
						return
					}
					if !handler(c, frame, i) {
						return
					}
				}
			}(conn)
		}
	}()
	return ln.Addr().String(), accepted
}

func handleDefaultHandshake(c net.Conn, frame []byte, pduLen uint16) bool {
	if len(frame) == 22 && frame[5] == 0xE0 {
		_, err := c.Write(makeCOTPConfirm(frame))
		return err == nil
	}
	if len(frame) == 25 && frame[7] == 0x32 && frame[17] == 0xF0 {
		_, err := c.Write(makePDUNegotiationReply(frame, pduLen))
		return err == nil
	}
	return false
}

func TestGos7ConnectContextIgnoresContextInHandshake(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in robinson/gos7 df9d9b0, not reported yet: ConnectContext ignores ctx during COTP and PDU negotiation")
	}
	t.Run("COTP", func(t *testing.T) {
		addr, _ := startFakeS7Server(t, func(c net.Conn, frame []byte, _ int) bool {
			time.Sleep(700 * time.Millisecond)
			return false
		})
		h := gos7.NewTCPClientHandler(addr, 0, 2)
		h.Timeout = 500 * time.Millisecond
		defer h.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		err := h.ConnectContext(ctx)
		elapsed := time.Since(start)
		if elapsed > 200*time.Millisecond {
			t.Errorf("ConnectContext ignored ctx deadline (50ms) during COTP handshake: blocked for %v, err=%v", elapsed.Round(time.Millisecond), err)
		}
	})

	t.Run("Negotiation", func(t *testing.T) {
		addr, _ := startFakeS7Server(t, func(c net.Conn, frame []byte, _ int) bool {
			if len(frame) == 22 && frame[5] == 0xE0 {
				_, err := c.Write(makeCOTPConfirm(frame))
				return err == nil
			}
			time.Sleep(700 * time.Millisecond)
			return false
		})
		h := gos7.NewTCPClientHandler(addr, 0, 2)
		h.Timeout = 500 * time.Millisecond
		defer h.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		err := h.ConnectContext(ctx)
		elapsed := time.Since(start)
		if elapsed > 200*time.Millisecond {
			t.Errorf("ConnectContext ignored ctx deadline (50ms) during PDU negotiation: blocked for %v, err=%v", elapsed.Round(time.Millisecond), err)
		}
	})
}

func TestGos7SendLeavesDeadConnOpenBlockingReconnect(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in robinson/gos7 df9d9b0, not reported yet: tcpTransporter.Send leaves dead/desynced conn open blocking reconnect")
	}
	t.Run("EOF", func(t *testing.T) {
		var accepted *atomic.Int32
		addr, acc := startFakeS7Server(t, func(c net.Conn, frame []byte, idx int) bool {
			if idx < 2 {
				return handleDefaultHandshake(c, frame, 480)
			}
			if accepted.Load() == 1 && idx == 2 {
				payload := []byte{0x12, 0x34}
				_, _ = c.Write(makeS7AckDataReadReply(frame, 0xFF, 0x04, uint16(len(payload)*8), payload))
				return false // close connection (EOF) right after reply 1
			}
			if accepted.Load() >= 2 {
				payload := []byte{0x56, 0x78}
				_, err := c.Write(makeS7AckDataReadReply(frame, 0xFF, 0x04, uint16(len(payload)*8), payload))
				return err == nil
			}
			return false
		})
		accepted = acc
		h := gos7.NewTCPClientHandler(addr, 0, 2)
		h.Timeout = 300 * time.Millisecond
		defer h.Close()

		if err := h.Connect(); err != nil {
			t.Fatalf("initial Connect failed: %v", err)
		}
		client := gos7.NewClient(h)
		buf := make([]byte, 2)
		if err := client.AGReadDB(1, 0, 2, buf); err != nil {
			t.Fatalf("first AGReadDB failed: %v", err)
		}
		time.Sleep(20 * time.Millisecond) // ensure server FIN arrives before req 2 writes
		err1 := client.AGReadDB(1, 0, 2, buf)
		if !errors.Is(err1, io.EOF) && !errors.Is(err1, syscall.ECONNRESET) {
			t.Fatalf("expected EOF/RST on second read, got %v", err1)
		}
		errRepeat := client.AGReadDB(1, 0, 2, buf)
		errConn := h.Connect()
		if errConn != nil || errRepeat != nil {
			t.Errorf("after disconnect (%v), Send left dead conn open: repeated AGReadDB=%v; subsequent Connect() failed without redialing (accepted=%d): %v", err1, errRepeat, accepted.Load(), errConn)
		}
	})

	t.Run("RST", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		var accepted atomic.Int32
		var firstFC atomic.Pointer[wiretest.FaultConn]
		var wg sync.WaitGroup
		defer func() {
			_ = ln.Close()
			wg.Wait()
		}()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				raw, err := ln.Accept()
				if err != nil {
					return
				}
				n := accepted.Add(1)
				fc := wiretest.WrapConn(raw, wiretest.StreamFault{})
				if n == 1 {
					firstFC.Store(fc)
				}
				wg.Add(1)
				go func(c *wiretest.FaultConn, connNum int32) {
					defer wg.Done()
					defer func() { _ = c.Close() }()
					for i := 0; ; i++ {
						frame, err := readTPKT(c)
						if err != nil {
							return
						}
						if i < 2 {
							if !handleDefaultHandshake(c, frame, 480) {
								return
							}
							continue
						}
						if connNum == 1 && i == 2 {
							c.Reset()
							return
						}
						payload := []byte{0xAB, 0xCD}
						if _, err := c.Write(makeS7AckDataReadReply(frame, 0xFF, 0x04, 16, payload)); err != nil {
							return
						}
					}
				}(fc, n)
			}
		}()

		h := gos7.NewTCPClientHandler(ln.Addr().String(), 0, 2)
		h.Timeout = 300 * time.Millisecond
		defer h.Close()
		if err := h.Connect(); err != nil {
			t.Fatalf("Connect failed: %v", err)
		}
		client := gos7.NewClient(h)
		buf := make([]byte, 2)
		err1 := client.AGReadDB(1, 0, 2, buf)
		if err1 == nil {
			t.Fatal("expected RST error on read 1")
		}
		errRepeat := client.AGReadDB(1, 0, 2, buf)
		errConn := h.Connect()
		if errConn != nil || errRepeat != nil {
			t.Errorf("after RST (%v), Send left dead conn open: repeated AGReadDB=%v; subsequent Connect() failed without redialing (accepted=%d): %v", err1, errRepeat, accepted.Load(), errConn)
		}
	})

	t.Run("InvalidPDUDesync", func(t *testing.T) {
		var accepted *atomic.Int32
		addr, acc := startFakeS7Server(t, func(c net.Conn, frame []byte, idx int) bool {
			if idx < 2 {
				return handleDefaultHandshake(c, frame, 480)
			}
			if accepted.Load() == 1 && idx == 2 {
				// TPKT length 500 (> 487 = pduSizeRequested+isoHSize), leaving 496 unread bytes on stream.
				bad := make([]byte, 500)
				bad[0] = 3
				binary.BigEndian.PutUint16(bad[2:], 500)
				_, err := c.Write(bad)
				return err == nil
			}
			_, err := c.Write(makeS7AckDataReadReply(frame, 0xFF, 0x04, 16, []byte{0xDE, 0xAD}))
			return err == nil
		})
		accepted = acc
		h := gos7.NewTCPClientHandler(addr, 0, 2)
		h.Timeout = 300 * time.Millisecond
		defer h.Close()
		if err := h.Connect(); err != nil {
			t.Fatalf("Connect failed: %v", err)
		}
		client := gos7.NewClient(h)
		buf := make([]byte, 2)
		err1 := client.AGReadDB(1, 0, 2, buf)
		if err1 == nil || !strings.Contains(err1.Error(), "invalid pdu") {
			t.Fatalf("expected invalid pdu error, got %v", err1)
		}
		errRepeat := client.AGReadDB(1, 0, 2, buf)
		errConn := h.Connect()
		if errConn != nil || errRepeat != nil {
			t.Errorf("after 's7: invalid pdu', Send left desynced conn open: repeated AGReadDB=%v; subsequent Connect() failed (accepted=%d): %v", errRepeat, accepted.Load(), errConn)
		}
	})
}

func TestGos7AGReadMultiShortReplyZeroPadsAndPanics(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in robinson/gos7 df9d9b0, not reported yet: AGReadMulti zero-pads short replies and panics on truncated/oversized items")
	}
	t.Run("ZeroPadsShortReply", func(t *testing.T) {
		addr, _ := startFakeS7Server(t, func(c net.Conn, frame []byte, idx int) bool {
			if idx < 2 {
				return handleDefaultHandshake(c, frame, 480)
			}
			// Item claims 10 bytes (80 bits) with rc=0xFF, ts=0x04, but carries 0 payload bytes.
			_, err := c.Write(makeS7AckDataReadReply(frame, 0xFF, 0x04, 80, nil))
			return err == nil
		})
		h := gos7.NewTCPClientHandler(addr, 0, 2)
		h.Timeout = 300 * time.Millisecond
		defer h.Close()
		if err := h.Connect(); err != nil {
			t.Fatal(err)
		}
		client := gos7.NewClient(h)
		dst := bytes.Repeat([]byte{0xAA}, 10)
		items := []gos7.S7DataItem{{
			Area: 0x84, WordLen: 0x02, DBNumber: 1, Start: 0, Amount: 10, Data: dst,
		}}
		err := client.AGReadMulti(items, 1)
		if err == nil {
			t.Errorf("AGReadMulti returned nil on truncated 25-byte reply claiming 10 data bytes, and overwrote caller buffer with % x", dst)
		}
	})

	t.Run("PanicsOnTruncatedTwoItemReply", func(t *testing.T) {
		addr, _ := startFakeS7Server(t, func(c net.Conn, frame []byte, idx int) bool {
			if idx < 2 {
				return handleDefaultHandshake(c, frame, 480)
			}
			rep := make([]byte, 22)
			rep[0] = 3
			binary.BigEndian.PutUint16(rep[2:], 22)
			rep[4], rep[5], rep[6] = 2, 0xF0, 0x80
			rep[7], rep[8] = 0x32, 0x03
			copy(rep[11:13], frame[11:13])
			rep[20] = 2    // itemsRead = 2, but only 1 byte follows
			rep[21] = 0x0A // item 0 error -> offset becomes 25 > len(22)
			_, err := c.Write(rep)
			return err == nil
		})
		h := gos7.NewTCPClientHandler(addr, 0, 2)
		h.Timeout = 300 * time.Millisecond
		defer h.Close()
		if err := h.Connect(); err != nil {
			t.Fatal(err)
		}
		client := gos7.NewClient(h)
		items := []gos7.S7DataItem{
			{Area: 0x84, WordLen: 0x02, DBNumber: 1, Start: 0, Amount: 2, Data: make([]byte, 2)},
			{Area: 0x84, WordLen: 0x02, DBNumber: 1, Start: 2, Amount: 2, Data: make([]byte, 2)},
		}
		var panicked any
		func() {
			defer func() { panicked = recover() }()
			_ = client.AGReadMulti(items, 2)
		}()
		if panicked != nil {
			t.Errorf("AGReadMulti panicked on truncated 2-item reply: %v", panicked)
		}
	})

	t.Run("PanicsWhenItemSizeExceeds1020", func(t *testing.T) {
		addr, _ := startFakeS7Server(t, func(c net.Conn, frame []byte, idx int) bool {
			if idx < 2 {
				return handleDefaultHandshake(c, frame, 480)
			}
			// Valid 25-byte frame claiming itemSize=1024 bytes (8192 bits).
			_, err := c.Write(makeS7AckDataReadReply(frame, 0xFF, 0x04, 8192, nil))
			return err == nil
		})
		h := gos7.NewTCPClientHandler(addr, 0, 2)
		h.Timeout = 300 * time.Millisecond
		defer h.Close()
		if err := h.Connect(); err != nil {
			t.Fatal(err)
		}
		client := gos7.NewClient(h)
		items := []gos7.S7DataItem{
			{Area: 0x84, WordLen: 0x02, DBNumber: 1, Start: 0, Amount: 2, Data: make([]byte, 2)},
		}
		var panicked any
		func() {
			defer func() { panicked = recover() }()
			_ = client.AGReadMulti(items, 1)
		}()
		if panicked != nil {
			t.Errorf("AGReadMulti panicked when itemSize > 1020: %v", panicked)
		}
	})
}

func TestGos7AGWriteMultiCounterAndShortReply(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in robinson/gos7 df9d9b0, not reported yet: AGWriteMulti/writeArea missing fallthrough on s7wlcounter and short reply panic")
	}
	t.Run("CounterDropsTransportSizeAndPayload", func(t *testing.T) {
		var captured []byte
		addr, _ := startFakeS7Server(t, func(c net.Conn, frame []byte, idx int) bool {
			if idx < 2 {
				return handleDefaultHandshake(c, frame, 480)
			}
			captured = append([]byte(nil), frame...)
			rep := make([]byte, 22)
			rep[0] = 3
			binary.BigEndian.PutUint16(rep[2:], 22)
			rep[4], rep[5], rep[6] = 2, 0xF0, 0x80
			rep[7], rep[8] = 0x32, 0x03
			copy(rep[11:13], frame[11:13])
			rep[20] = 1
			rep[21] = 0xFF
			_, err := c.Write(rep)
			return err == nil
		})
		h := gos7.NewTCPClientHandler(addr, 0, 2)
		h.Timeout = 300 * time.Millisecond
		defer h.Close()
		if err := h.Connect(); err != nil {
			t.Fatal(err)
		}
		client := gos7.NewClient(h)
		items := []gos7.S7DataItem{{
			Area: 0x1C, WordLen: 0x1C, Amount: 1, Data: []byte{0x12, 0x34},
		}}
		if err := client.AGWriteMulti(items, 1); err != nil {
			t.Fatalf("AGWriteMulti error: %v", err)
		}
		// Header(19) + ParamItem(12) = 31; Data item starts at 31: [reserved, ts, lenHi, lenLo, payload...]
		dataItem := captured[31:]
		if dataItem[1] != 0x09 || binary.BigEndian.Uint16(dataItem[2:4]) != 2 || len(dataItem) != 6 {
			t.Errorf("AGWriteMulti counter data item malformed (missing fallthrough on case s7wlcounter): got % x (ts=0x%02x len=%d)", dataItem, dataItem[1], len(dataItem))
		}
	})

	t.Run("WriteAreaCounterWrongTransportSizeAndHighByte", func(t *testing.T) {
		var captured []byte
		addr, _ := startFakeS7Server(t, func(c net.Conn, frame []byte, idx int) bool {
			if idx < 2 {
				return handleDefaultHandshake(c, frame, 480)
			}
			captured = append([]byte(nil), frame...)
			rep := make([]byte, 22)
			rep[0] = 3
			binary.BigEndian.PutUint16(rep[2:], 22)
			rep[4], rep[5], rep[6] = 2, 0xF0, 0x80
			rep[7], rep[8] = 0x32, 0x03
			copy(rep[11:13], frame[11:13])
			rep[21] = 0xFF
			_, err := c.Write(rep)
			return err == nil
		})
		h := gos7.NewTCPClientHandler(addr, 0, 2)
		h.Timeout = 300 * time.Millisecond
		defer h.Close()
		if err := h.Connect(); err != nil {
			t.Fatal(err)
		}
		client := gos7.NewClient(h)
		if err := client.AGWriteCT(0, 1, []byte{0x42}); err != nil {
			t.Fatalf("AGWriteCT error: %v", err)
		}
		if captured[32] != 0x09 {
			t.Errorf("AGWriteCT sent transport size 0x%02x (tsResByte), want 0x09 (tsResOctet) due to empty case s7wlcounter", captured[32])
		}
	})

	t.Run("ShortReplyPanics", func(t *testing.T) {
		addr, _ := startFakeS7Server(t, func(c net.Conn, frame []byte, idx int) bool {
			if idx < 2 {
				return handleDefaultHandshake(c, frame, 480)
			}
			rep := make([]byte, 20)
			rep[0] = 3
			binary.BigEndian.PutUint16(rep[2:], 20)
			rep[4], rep[5], rep[6] = 2, 0xF0, 0x80
			rep[7], rep[8] = 0x32, 0x03
			copy(rep[11:13], frame[11:13])
			_, err := c.Write(rep)
			return err == nil
		})
		h := gos7.NewTCPClientHandler(addr, 0, 2)
		h.Timeout = 300 * time.Millisecond
		defer h.Close()
		if err := h.Connect(); err != nil {
			t.Fatal(err)
		}
		client := gos7.NewClient(h)
		items := []gos7.S7DataItem{{
			Area: 0x84, WordLen: 0x02, DBNumber: 1, Start: 0, Amount: 1, Data: []byte{0x01},
		}}
		var panicked any
		func() {
			defer func() { panicked = recover() }()
			_ = client.AGWriteMulti(items, 1)
		}()
		if panicked != nil {
			t.Errorf("AGWriteMulti panicked on 20-byte Ack_Data reply: %v", panicked)
		}
	})
}

func TestGos7ReadSzlAndGetOrderCode(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in robinson/gos7 df9d9b0, not reported yet: multi-slice readSzl wipes prior data and GetOrderCode panics")
	}
	t.Run("MultiSliceWipesPriorData", func(t *testing.T) {
		addr, _ := startFakeS7Server(t, func(c net.Conn, frame []byte, idx int) bool {
			if idx < 2 {
				return handleDefaultHandshake(c, frame, 480)
			}
			if idx == 2 {
				// First SZL slice: done=0x01 (more slices), dataSZL=16 bytes of 'A' (wire len = 16+8 = 24)
				rep := make([]byte, 41+16)
				rep[0] = 3
				binary.BigEndian.PutUint16(rep[2:], uint16(len(rep)))
				rep[4], rep[5], rep[6] = 2, 0xF0, 0x80
				rep[7], rep[8] = 0x32, 0x07
				copy(rep[11:13], frame[11:13])
				rep[24] = 1    // seqIn
				rep[26] = 0x01 // more slices follow
				rep[29] = 0xFF
				binary.BigEndian.PutUint16(rep[31:], 16+8)
				binary.BigEndian.PutUint16(rep[37:], 28) // LengthHeader
				binary.BigEndian.PutUint16(rep[39:], 1)  // NumberOfDataRecord
				copy(rep[41:], bytes.Repeat([]byte{'A'}, 16))
				_, err := c.Write(rep)
				return err == nil
			}
			// Second SZL slice: done=0x00, 16 bytes of 'B'
			rep := make([]byte, 37+16)
			rep[0] = 3
			binary.BigEndian.PutUint16(rep[2:], uint16(len(rep)))
			rep[4], rep[5], rep[6] = 2, 0xF0, 0x80
			rep[7], rep[8] = 0x32, 0x07
			copy(rep[11:13], frame[11:13])
			rep[24] = 2
			rep[26] = 0x00 // done
			rep[29] = 0xFF
			binary.BigEndian.PutUint16(rep[31:], 16)
			copy(rep[37:], bytes.Repeat([]byte{'B'}, 16))
			_, err := c.Write(rep)
			return err == nil
		})
		h := gos7.NewTCPClientHandler(addr, 0, 2)
		h.Timeout = 300 * time.Millisecond
		defer h.Close()
		if err := h.Connect(); err != nil {
			t.Fatal(err)
		}
		client := gos7.NewClient(h)
		cp, err := client.GetCPInfo()
		if err != nil {
			t.Fatalf("GetCPInfo failed: %v", err)
		}
		// Slice 1 bytes [2:4] were 0x4141 ('AA'); wiped to 0x0000 by readSzl!
		if cp.MaxPduLength != 0x4141 {
			t.Errorf("multi-slice readSzl wiped first slice bytes to zero: got MaxPduLength=0x%04x, want 0x4141", cp.MaxPduLength)
		}
	})

	t.Run("GetOrderCodeAlwaysPanics", func(t *testing.T) {
		addr, _ := startFakeS7Server(t, func(c net.Conn, frame []byte, idx int) bool {
			if idx < 2 {
				return handleDefaultHandshake(c, frame, 480)
			}
			payload := make([]byte, 28)
			copy(payload[2:], "6ES7 151-8AB01-0AB0 ")
			payload[25], payload[26], payload[27] = 1, 2, 3
			rep := make([]byte, 41+len(payload))
			rep[0] = 3
			binary.BigEndian.PutUint16(rep[2:], uint16(len(rep)))
			rep[4], rep[5], rep[6] = 2, 0xF0, 0x80
			rep[7], rep[8] = 0x32, 0x07
			copy(rep[11:13], frame[11:13])
			rep[26] = 0x00
			rep[29] = 0xFF
			binary.BigEndian.PutUint16(rep[31:], uint16(len(payload)+8))
			copy(rep[41:], payload)
			_, err := c.Write(rep)
			return err == nil
		})
		h := gos7.NewTCPClientHandler(addr, 0, 2)
		h.Timeout = 300 * time.Millisecond
		defer h.Close()
		if err := h.Connect(); err != nil {
			t.Fatal(err)
		}
		client := gos7.NewClient(h)
		var panicked any
		func() {
			defer func() { panicked = recover() }()
			_, _ = client.GetOrderCode()
		}()
		if panicked != nil {
			t.Errorf("GetOrderCode panicked (readSzl never sets named return size): %v", panicked)
		}
	})
}

func TestGos7NegotiatedSmallPDULengthPanicsAndLoops(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in robinson/gos7 df9d9b0, not reported yet: negotiatePduLength accepts 1..34 causing panic and infinite loop")
	}
	t.Run("WriteAreaPanicsOnPDU20", func(t *testing.T) {
		addr, _ := startFakeS7Server(t, func(c net.Conn, frame []byte, idx int) bool {
			return handleDefaultHandshake(c, frame, 20)
		})
		h := gos7.NewTCPClientHandler(addr, 0, 2)
		h.Timeout = 300 * time.Millisecond
		defer h.Close()
		if err := h.Connect(); err != nil {
			t.Fatalf("Connect accepted PDULength=20: %v", err)
		}
		client := gos7.NewClient(h)
		var panicked any
		func() {
			defer func() { panicked = recover() }()
			_ = client.AGWriteDB(1, 0, 4, []byte{1, 2, 3, 4})
		}()
		if panicked != nil {
			t.Errorf("AGWriteDB panicked with negotiated PDULength=20: %v", panicked)
		}
	})

	t.Run("ReadAreaLoopsZeroElementsOnPDU18", func(t *testing.T) {
		var zeroElemReqs atomic.Int32
		addr, _ := startFakeS7Server(t, func(c net.Conn, frame []byte, idx int) bool {
			if idx < 2 {
				return handleDefaultHandshake(c, frame, 18)
			}
			numElem := binary.BigEndian.Uint16(frame[23:25])
			if numElem == 0 {
				if zeroElemReqs.Add(1) >= 3 {
					return false // break the infinite loop after proving it repeats
				}
			}
			_, err := c.Write(makeS7AckDataReadReply(frame, 0xFF, 0x04, 0, nil))
			return err == nil
		})
		h := gos7.NewTCPClientHandler(addr, 0, 2)
		h.Timeout = 300 * time.Millisecond
		defer h.Close()
		if err := h.Connect(); err != nil {
			t.Fatalf("Connect accepted PDULength=18: %v", err)
		}
		client := gos7.NewClient(h)
		_ = client.AGReadDB(1, 0, 4, make([]byte, 4))
		if zeroElemReqs.Load() >= 3 {
			t.Errorf("AGReadDB entered infinite loop sending 0-element read requests with negotiated PDULength=18 (saw %d consecutive 0-element requests)", zeroElemReqs.Load())
		}
	})
}

func TestGos7TruncatedBlockInfoAndPGListBlocksSwallowsErrors(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in robinson/gos7 df9d9b0 (PGListBlocks symptom https://github.com/robinson/gos7/issues/85): GetAgBlockInfo panics on truncated reply, PGListBlocks swallows errors, AGReadCT/AGWriteCT drop high byte")
	}
	t.Run("GetAgBlockInfoPanicsOn40ByteReply", func(t *testing.T) {
		addr, _ := startFakeS7Server(t, func(c net.Conn, frame []byte, idx int) bool {
			if idx < 2 {
				return handleDefaultHandshake(c, frame, 480)
			}
			rep := make([]byte, 40)
			rep[0] = 3
			binary.BigEndian.PutUint16(rep[2:], 40)
			rep[4], rep[5], rep[6] = 2, 0xF0, 0x80
			rep[7], rep[8] = 0x32, 0x07
			copy(rep[11:13], frame[11:13])
			_, err := c.Write(rep)
			return err == nil
		})
		h := gos7.NewTCPClientHandler(addr, 0, 2)
		h.Timeout = 300 * time.Millisecond
		defer h.Close()
		if err := h.Connect(); err != nil {
			t.Fatal(err)
		}
		client := gos7.NewClient(h)
		var panicked any
		var stack string
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = r
					stack = string(debug.Stack())
				}
			}()
			_, _ = client.GetAgBlockInfo(65, 1)
		}()
		if panicked != nil {
			lines := strings.Split(stack, "\n")
			top := strings.Join(lines[:min(len(lines), 16)], "\n")
			t.Errorf("GetAgBlockInfo panicked on 40-byte reply (only checked length > 32): %v\n%s", panicked, top)
		}
	})

	t.Run("PGListBlocksSwallowsFirst7Errors", func(t *testing.T) {
		var reqCount atomic.Int32
		addr, _ := startFakeS7Server(t, func(c net.Conn, frame []byte, idx int) bool {
			if idx < 2 {
				return handleDefaultHandshake(c, frame, 480)
			}
			n := reqCount.Add(1)
			rep := make([]byte, 37)
			rep[0] = 3
			binary.BigEndian.PutUint16(rep[2:], 37)
			rep[4], rep[5], rep[6] = 2, 0xF0, 0x80
			rep[7], rep[8] = 0x32, 0x03
			copy(rep[11:13], frame[11:13])
			if n < 8 {
				// Return S7 error on first 7 calls.
				rep[17], rep[18] = 0x81, 0x04
			} else {
				// Only 8th call (blockSFC) succeeds with block #7.
				rep[33], rep[34] = 0x00, 0x07
			}
			_, err := c.Write(rep)
			return err == nil
		})
		h := gos7.NewTCPClientHandler(addr, 0, 2)
		h.Timeout = 300 * time.Millisecond
		defer h.Close()
		if err := h.Connect(); err != nil {
			t.Fatal(err)
		}
		client := gos7.NewClient(h)
		list, err := client.PGListBlocks()
		if err == nil {
			t.Errorf("PGListBlocks returned nil despite 7/8 failing pgBlockList calls (requests=%d, SFCList=%v)", reqCount.Load(), list.SFCList)
		}
	})
	t.Run("AGReadCTAndWriteCTDropHighByte", func(t *testing.T) {
		var captured []byte
		addr, _ := startFakeS7Server(t, func(c net.Conn, frame []byte, idx int) bool {
			if idx < 2 {
				return handleDefaultHandshake(c, frame, 480)
			}
			captured = append([]byte(nil), frame...)
			if frame[17] == 0x05 {
				rep := make([]byte, 22)
				rep[0] = 3
				binary.BigEndian.PutUint16(rep[2:], 22)
				rep[4], rep[5], rep[6] = 2, 0xF0, 0x80
				rep[7], rep[8] = 0x32, 0x03
				copy(rep[11:13], frame[11:13])
				rep[21] = 0xFF
				_, err := c.Write(rep)
				return err == nil
			}
			// Return 16-bit counter value 0x1234 (little-endian pair in sbuffer[0:2] -> high byte is 0x12).
			_, err := c.Write(makeS7AckDataReadReply(frame, 0xFF, 0x09, 2, []byte{0x34, 0x12}))
			return err == nil
		})
		h := gos7.NewTCPClientHandler(addr, 0, 2)
		h.Timeout = 300 * time.Millisecond
		defer h.Close()
		if err := h.Connect(); err != nil {
			t.Fatal(err)
		}
		client := gos7.NewClient(h)
		buf := make([]byte, 1)
		if err := client.AGReadCT(0, 1, buf); err != nil {
			t.Fatal(err)
		}
		if buf[0] != 0x34 || len(captured) == 0 {
			t.Fatalf("unexpected AGReadCT buf=% x", buf)
		}
		// Write back: high byte is always 0x00 regardless of value because buffer is []byte.
		if err := client.AGWriteCT(0, 1, []byte{0xFF}); err != nil {
			t.Fatal(err)
		}
		// Read path also silently discards sbuffer[1] (0x12) via byte(uint(0x12)<<8 + uint(0x34)).
		t.Errorf("AGReadCT/AGWriteCT shift byte values by 8 bits (drops high byte): AGReadCT returned % x (dropped 0x12); AGWriteCT sent payload % x", buf, captured[35:])
	})
}
