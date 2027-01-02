package snmptest

import (
	"context"
	"errors"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
)

func TestSynctestTrapReceiverEngineTimeRollover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srvConn, cliConn := wiretest.NewPacketPair()
		defer cliConn.Close()

		r := NewUnstartedTrapReceiver(t)
		r.PacketConn = srvConn
		r.SetEngineBoots(1)
		u := V3User{Name: "u", AuthProtocol: AuthSHA256, AuthPass: "authpass123"}
		r.SetUser(u)
		r.Start()
		defer r.Close()
		eid := r.EngineID()

		time.Sleep(time.Duration(int64(math.MaxInt32)+10) * time.Second)

		raw, err := encodeV3Message(Packet{
			Version:   Version3,
			PDUType:   PDUInformRequest,
			RequestID: 1,
			V3: &V3Header{
				MsgID:         1,
				MaxSize:       1500,
				Flags:         v3FlagAuth | v3FlagReportable,
				SecurityModel: 3,
				EngineID:      eid,
				EngineBoots:   1,
				EngineTime:    0,
				UserName:      "u",
			},
		}, &u)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cliConn.WriteTo(raw, srvConn.LocalAddr()); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 4096)
		n, _, err := cliConn.ReadFrom(buf)
		if err != nil {
			t.Fatal(err)
		}
		rep, err := decodeV3Message(buf[:n], func(name string, _ []byte) (V3User, bool) {
			return u, name == u.Name
		})
		if err != nil {
			t.Fatalf("decode report: %v", err)
		}
		if rep.PDUType != PDUReport || rep.V3.EngineBoots != 2 || rep.V3.EngineTime != 9 {
			t.Fatalf("TrapReceiver rollover Report = (type=%v boots=%d time=%d), want (Report, 2, 9)",
				rep.PDUType, rep.V3.EngineBoots, rep.V3.EngineTime)
		}
	})
}

func TestTrapReceiverEmptyUserNameNoAuthRejected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srvConn, cliConn := wiretest.NewPacketPair()
		defer cliConn.Close()

		r := NewUnstartedTrapReceiver(t) // zero users registered
		r.PacketConn = srvConn
		r.Start()
		defer r.Close()

		trapEmpty, err := (Packet{
			Version:   Version3,
			PDUType:   PDUTrapV2,
			RequestID: 1,
			V3:        &V3Header{MsgID: 1, MaxSize: 1500, Flags: 0x00, SecurityModel: 3, EngineID: []byte{1, 2, 3, 4}, UserName: ""},
		}).MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cliConn.WriteTo(trapEmpty, srvConn.LocalAddr()); err != nil {
			t.Fatal(err)
		}

		infEmpty, err := (Packet{
			Version:   Version3,
			PDUType:   PDUInformRequest,
			RequestID: 2,
			V3:        &V3Header{MsgID: 2, MaxSize: 1500, Flags: 0x00, SecurityModel: 3, EngineID: r.EngineID(), UserName: ""},
		}).MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cliConn.WriteTo(infEmpty, srvConn.LocalAddr()); err != nil {
			t.Fatal(err)
		}

		if _, err := r.WaitFor(context.Background(), func(Trap) bool { return r.Count() == 2 }); err != nil {
			t.Fatalf("WaitFor: %v", err)
		}
		traps := r.Traps()
		if !errors.Is(traps[0].ParseErr, ErrUnknownUserName) {
			t.Fatalf("empty-UserName TrapV2 ParseErr = %v, want ErrUnknownUserName", traps[0].ParseErr)
		}
		if !errors.Is(traps[1].ParseErr, ErrUnknownUserName) {
			t.Fatalf("empty-UserName InformRequest ParseErr = %v, want ErrUnknownUserName", traps[1].ParseErr)
		}
		_ = cliConn.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		buf := make([]byte, 512)
		if n, _, err := cliConn.ReadFrom(buf); err == nil {
			t.Fatalf("expected no ACK for rejected empty-UserName inform, got %d bytes", n)
		}
	})
}
