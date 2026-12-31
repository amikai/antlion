package iotmaster_test

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/modbustest"
	"github.com/amikai/testkit/wiretest"
	"github.com/amikai/testkit/wiretest/wrap"

	"github.com/god-jason/iot-master/pkg/protocol"
	"github.com/god-jason/iot-master/pkg/protocol/modbus"
	"github.com/god-jason/iot-master/pkg/thing"
)

// startProtocolBridge mirrors internal/gateway/server.go:OnTraffic:
// reads bytes from conn into an accumulation buffer and repeatedly calls proto.OnData
// until consumed <= 0.
func startProtocolBridge(conn net.Conn, proto protocol.Protocol) func() {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		tmp := make([]byte, 256)
		var buf []byte
		for {
			n, err := conn.Read(tmp)
			if n > 0 {
				buf = append(buf, tmp[:n]...)
				for len(buf) > 0 {
					consumed, _ := proto.OnData(buf)
					if consumed <= 0 {
						break
					}
					if consumed > len(buf) {
						consumed = len(buf)
					}
					buf = buf[consumed:]
				}
			}
			if err != nil {
				return
			}
		}
	}()
	return func() {
		_ = conn.Close()
		wg.Wait()
	}
}

// Bug 1: Fragmented Modbus RTU read response (>= 8 bytes in first TCP segment,
// e.g. 4 registers = 13 bytes split 8+5) is misclassified by DecodeRTU as ErrCRC
// instead of ErrNeedMore, causing RTUProtocol.OnData to discard byte 0 and
// permanently destroy the response frame so Poll/Read times out.
func TestModbusRTUFragmentedReadResponseDestroyed(t *testing.T) {
	skipUpstreamBug(t, "modbus RTU-over-TCP misclassifies fragmented >8-byte read response as ErrCRC and drops byte 0")

	synctest.Test(t, func(t *testing.T) {
		const modelID = "repro-rtu-frag-model"
		err := protocol.RegisterModel(modelID, &thing.Model{
			Protocol: protocol.RTU,
			Properties: []thing.Property{
				{Key: "r0", Address: "40001", Format: "uint16"},
				{Key: "r1", Address: "40002", Format: "uint16"},
				{Key: "r2", Address: "40003", Format: "uint16"},
				{Key: "r3", Address: "40004", Format: "uint16"},
			},
		})
		if err != nil {
			t.Fatalf("RegisterModel: %v", err)
		}
		defer protocol.UnregisterModel(modelID)

		srvRaw, cliRaw := wiretest.NewPipePair()
		// Segment inbound reads on the client side into 8-byte chunks with a 10ms gap,
		// so a 13-byte FC3 read response (addr+fc+byteCount+8B data+2B CRC) arrives as 8B then 5B.
		cliConn := wrap.WrapConn(cliRaw, wrap.StreamFault{
			MaxSegment: 8,
			Delay:      10 * time.Millisecond,
			Direction:  wiretest.DirInbound,
			Seed:       1,
		})

		// Simulated Modbus RTU slave that responds with 4 holding registers: [10, 20, 30, 40].
		var slaveWG sync.WaitGroup
		slaveWG.Add(1)
		go func() {
			defer slaveWG.Done()
			reqBuf := make([]byte, 64)
			var pending []byte
			for {
				n, rerr := srvRaw.Read(reqBuf)
				if n > 0 {
					pending = append(pending, reqBuf[:n]...)
					for len(pending) >= 8 {
						frame, rest, derr := modbus.DecodeRTU(pending)
						if derr == modbus.ErrNeedMore {
							break
						}
						if derr != nil {
							pending = pending[1:]
							continue
						}
						pending = rest
						// FC3 read response: byteCount=8 + 4 uint16 registers
						pdu := []byte{8, 0, 10, 0, 20, 0, 30, 0, 40}
						resp := modbus.EncodeRTU(frame.Addr, frame.FC, pdu)
						_, _ = srvRaw.Write(resp)
					}
				}
				if rerr != nil {
					return
				}
			}
		}()

		proto := modbus.NewRTUProtocol()
		if err := proto.Attach(cliConn, nil); err != nil {
			t.Fatalf("Attach: %v", err)
		}
		if err := proto.Mount("dev1", "1", modelID); err != nil {
			t.Fatalf("Mount: %v", err)
		}
		stopBridge := startProtocolBridge(cliConn, proto)
		defer func() {
			_ = proto.Close()
			_ = srvRaw.Close()
			stopBridge()
			slaveWG.Wait()
		}()

		vals, err := proto.Poll("dev1", 3*time.Second)
		if err != nil {
			t.Fatalf("Poll failed on valid fragmented 13-byte RTU response (8B+5B): %v", err)
		}
		if vals["r0"] != float64(10) || vals["r3"] != float64(40) {
			t.Fatalf("unexpected decoded values: %+v", vals)
		}
	})
}

// Bug 2: Modbus RTU exception response (fc | 0x80) never matches pending key
// slave:fc in RTUProtocol.OnData because bit 7 (0x80) is not masked off.
// The exception is silently discarded and Read/Poll hangs until timeout.
func TestModbusRTUExceptionResponseHangsUntilTimeout(t *testing.T) {
	skipUpstreamBug(t, "modbus RTU OnData does not clear bit 7 on exception FC so pending request hangs until timeout")

	synctest.Test(t, func(t *testing.T) {
		const modelID = "repro-rtu-exc-model"
		err := protocol.RegisterModel(modelID, &thing.Model{
			Protocol: protocol.RTU,
			Properties: []thing.Property{
				{Key: "temp", Address: "40001", Format: "uint16"},
			},
		})
		if err != nil {
			t.Fatalf("RegisterModel: %v", err)
		}
		defer protocol.UnregisterModel(modelID)

		srvRaw, cliRaw := wiretest.NewPipePair()

		var slaveWG sync.WaitGroup
		slaveWG.Add(1)
		go func() {
			defer slaveWG.Done()
			buf := make([]byte, 64)
			n, rerr := srvRaw.Read(buf)
			if rerr != nil || n < 8 {
				return
			}
			frame, _, derr := modbus.DecodeRTU(buf[:n])
			if derr != nil {
				return
			}
			// Return standard Modbus exception: FC | 0x80 (0x83), Exception Code 0x02 (Illegal Data Address).
			excResp := modbus.EncodeRTU(frame.Addr, frame.FC|0x80, []byte{0x02})
			_, _ = srvRaw.Write(excResp)
		}()

		proto := modbus.NewRTUProtocol()
		if err := proto.Attach(cliRaw, nil); err != nil {
			t.Fatalf("Attach: %v", err)
		}
		if err := proto.Mount("dev1", "1", modelID); err != nil {
			t.Fatalf("Mount: %v", err)
		}
		stopBridge := startProtocolBridge(cliRaw, proto)
		defer func() {
			_ = proto.Close()
			_ = srvRaw.Close()
			stopBridge()
			slaveWG.Wait()
		}()

		start := time.Now()
		_, err = proto.Read("dev1", "temp", 3*time.Second)
		elapsed := time.Since(start)

		if err == nil {
			t.Fatalf("expected Modbus exception error, got nil")
		}
		if errors.Is(err, protocol.ErrTimeout) || !strings.Contains(err.Error(), "exception") {
			t.Fatalf("expected immediate Modbus exception error (fc=83 exc=02), instead waited %v and got: %v", elapsed, err)
		}
	})
}

// Bug 3: Modbus silent data corruption verified end-to-end against modbustest over wiretest.Net:
//
//	(a) uint8 and int8 holding registers silently decode to 0 because toFloat64 omits uint8/int8.
//	(b) Write silently truncates fractional float32/float64 and scaled decimal values to int
//	    via reverseEnum before encoding to registers.
func TestModbusTCPSilentDataCorruption_Uint8AndFloatWrite(t *testing.T) {
	skipUpstreamBug(t, "modbus uint8/int8 decode to 0 and float/scaled writes truncate to integers")

	synctest.Test(t, func(t *testing.T) {
		const modelID = "repro-tcp-corrupt-model"
		err := protocol.RegisterModel(modelID, &thing.Model{
			Protocol: protocol.TCP,
			Properties: []thing.Property{
				{Key: "u8_reg", Address: "40001", Format: "uint8"},
				{Key: "i8_reg", Address: "40002", Format: "int8"},
				{Key: "f32_reg", Address: "40003", Format: "float32"},
				{Key: "scaled_reg", Address: "40005", Format: "uint16", Rate: 0.1},
			},
		})
		if err != nil {
			t.Fatalf("RegisterModel: %v", err)
		}
		defer protocol.UnregisterModel(modelID)

		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		ln := vnet.MustListen("tcp", "10.0.0.1:502")
		srv := modbustest.NewUnstartedServer(t)
		srv.Listener = ln
		srv.Start()
		defer srv.Close()

		// Seed unit 1 holding registers:
		// 40001 (addr 0): 0x2A00 -> first byte is uint8(42)
		// 40002 (addr 1): 0xF600 -> first byte is int8(-10)
		u1 := srv.Unit(1)
		u1.SetHoldingRegisters(0, 0x2A00, 0xF600)

		conn, err := vnet.DialContext(context.Background(), "tcp", srv.Addr)
		if err != nil {
			t.Fatalf("DialContext: %v", err)
		}

		proto := modbus.NewTCPProtocol()
		if err := proto.Attach(conn, nil); err != nil {
			t.Fatalf("Attach: %v", err)
		}
		if err := proto.Mount("dev1", "1", modelID); err != nil {
			t.Fatalf("Mount: %v", err)
		}
		stopBridge := startProtocolBridge(conn, proto)
		defer func() {
			_ = proto.Close()
			stopBridge()
		}()

		// (a) Read uint8 and int8 holding registers.
		u8Val, err := proto.Read("dev1", "u8_reg", 2*time.Second)
		if err != nil {
			t.Fatalf("Read u8_reg: %v", err)
		}
		i8Val, err := proto.Read("dev1", "i8_reg", 2*time.Second)
		if err != nil {
			t.Fatalf("Read i8_reg: %v", err)
		}
		if u8Val != float64(42) {
			t.Errorf("uint8 register corrupted: got %v (%T), want 42", u8Val, u8Val)
		}
		if i8Val != float64(-10) {
			t.Errorf("int8 register corrupted: got %v (%T), want -10", i8Val, i8Val)
		}

		// (b) Write float32 (25.75) and scaled decimal (12.5 with Rate=0.1 -> raw register 125).
		if err := proto.Write("dev1", "f32_reg", float64(25.75), 2*time.Second); err != nil {
			t.Fatalf("Write f32_reg: %v", err)
		}
		regs := u1.HoldingRegisters(2, 2)
		gotF32 := math.Float32frombits(uint32(regs[0])<<16 | uint32(regs[1]))
		if math.Abs(float64(gotF32)-25.75) > 1e-5 {
			t.Errorf("float32 write truncated: PLC received %v (regs=%04X %04X), want 25.75", gotF32, regs[0], regs[1])
		}

		if err := proto.Write("dev1", "scaled_reg", float64(12.5), 2*time.Second); err != nil {
			t.Fatalf("Write scaled_reg: %v", err)
		}
		scaledRaw := u1.HoldingRegisters(4, 1)[0]
		if scaledRaw != 125 {
			t.Errorf("scaled decimal write truncated: PLC received raw register %d, want 125 (for 12.5 / 0.1)", scaledRaw)
		}
		_ = binary.BigEndian
		_ = io.EOF
	})
}

// Bug 4: baseProtocol.Close() reassigns b.devices = sync.Map{} without synchronizing
// with concurrent Mount/UnMount/Poll/Read/Write calls (which access b.devices lock-free).
func TestModbusCloseSyncMapDataRace(t *testing.T) {
	skipUpstreamBug(t, "modbus baseProtocol.Close reassigns sync.Map without synchronization")

	synctest.Test(t, func(t *testing.T) {
		const modelID = "repro-close-race-model"
		err := protocol.RegisterModel(modelID, &thing.Model{
			Protocol: protocol.TCP,
			Properties: []thing.Property{
				{Key: "r0", Address: "40001", Format: "uint16"},
			},
		})
		if err != nil {
			t.Fatalf("RegisterModel: %v", err)
		}
		defer protocol.UnregisterModel(modelID)

		srvRaw, cliRaw := wiretest.NewPipePair()
		defer srvRaw.Close()
		defer cliRaw.Close()

		proto := modbus.NewTCPProtocol()
		if err := proto.Attach(cliRaw, nil); err != nil {
			t.Fatalf("Attach: %v", err)
		}
		if err := proto.Mount("dev1", "1", modelID); err != nil {
			t.Fatalf("Mount: %v", err)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, _ = proto.Read("dev1", "r0", 10*time.Millisecond)
		}()
		go func() {
			defer wg.Done()
			<-start
			_ = proto.Close()
		}()
		close(start)
		wg.Wait()
	})
}
