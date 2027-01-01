package amqp_test

import (
	"context"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Azure/go-amqp"
	"github.com/amikai/antlion/wiretest"
)

// TestGoAMQPSenderLinkCreditUnderflow proves Azure/go-amqp violates OASIS AMQP
// 1.0 Part 2 §2.6.7 ("Flow Control"):
//
//	"If the link-credit is less than or equal to zero, i.e., the delivery-count
//	is the same as or greater than the delivery-limit, a sender MUST NOT send
//	more messages."
//
// When the receiver grants 1 credit (dc=0, lc=1), the sender transmits delivery 0
// (sender dc=1, lc=0), and the receiver sends a FLOW with dc=0, lc=0 before
// observing delivery 0, sender.go computes uint32(0) - uint32(1) + uint32(0) =
// 4294967295 (math.MaxUint32) and sends past the delivery limit.
func TestGoAMQPSenderLinkCreditUnderflow(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in Azure/go-amqp 99c560a (v1.7.0), not reported yet: Sender linkCredit underflows uint32 to math.MaxUint32 on credit reduction while transfers are in flight")
	}

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		ln := vnet.MustListen("tcp", "10.0.1.1:5672")
		defer ln.Close()

		var (
			mu        sync.Mutex
			transfers int
			echoedLC  *uint32
		)
		done := make(chan struct{})
		go func() {
			defer close(done)
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close()

			if _, err := goamqpReadProtoHeader(c); err != nil {
				return
			}
			_ = goamqpWriteAll(c, goamqpProtoHeader)

			var (
				sessCh    uint16
				firstXfer = true
			)
			for {
				fr, err := goamqpReadRawFrame(c)
				if err != nil {
					return
				}
				switch fr.desc {
				case goamqpDescOpen:
					_ = goamqpWriteAll(c, goamqpFrameOpen("broker", 65536, 65535, 60000))
				case goamqpDescBegin:
					sessCh = fr.channel
					_ = goamqpWriteAll(c, goamqpFrameBegin(0, sessCh, 0, 100, 100))
				case goamqpDescAttach:
					name := goamqpMustField[string](fr.fields, 0)
					_ = goamqpWriteAll(c, goamqpFrameAttachServerReceiver(0, name, 0, "q"))
					_ = goamqpWriteAll(c, goamqpFrameFlow(0, 0, 100, 0, 100, 0, 0, 1, false))
				case goamqpDescTransfer:
					mu.Lock()
					transfers++
					mu.Unlock()
					did := goamqpMustField[uint32](fr.fields, 1)
					if firstXfer {
						firstXfer = false
						// Send FLOW(dc=0, lc=0) before Disposition so nextIncomingID=0, dc=0 is
						// causally consistent with a broker revoking credit before observing transfer 0.
						_ = goamqpWriteAll(c, goamqpFrameFlow(0, 0, 100, 0, 100, 0, 0, 0, true))
					}
					_ = goamqpWriteAll(c, goamqpFrameDisposition(0, true, did, true))
				case goamqpDescFlow:
					if len(fr.fields) > 6 && fr.fields[6] != nil {
						v := fr.fields[6].(uint32)
						mu.Lock()
						echoedLC = &v
						mu.Unlock()
					}
				case goamqpDescDetach:
					_ = goamqpWriteAll(c, goamqpFrameDetach(0, 0, true))
				case goamqpDescEnd:
					_ = goamqpWriteAll(c, goamqpFrameEnd(0))
				case goamqpDescClose:
					_ = goamqpWriteAll(c, goamqpFrameClose())
					return
				}
			}
		}()

		cliHost := vnet.NewHost("10.0.0.10")
		nc, err := cliHost.DialContext(t.Context(), "tcp", "10.0.1.1:5672")
		if err != nil {
			t.Fatalf("dial: %v", err)
		}

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		conn, err := amqp.NewConn(ctx, nc, nil)
		if err != nil {
			t.Fatalf("NewConn: %v", err)
		}
		sess, err := conn.NewSession(ctx, nil)
		if err != nil {
			t.Fatalf("NewSession: %v", err)
		}
		snd, err := sess.NewSender(ctx, "q", nil)
		if err != nil {
			t.Fatalf("NewSender: %v", err)
		}

		if err := snd.Send(ctx, amqp.NewMessage([]byte("m0")), nil); err != nil {
			t.Fatalf("Send m0: %v", err)
		}
		time.Sleep(50 * time.Millisecond)

		sendCtx, sendCancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		err2 := snd.Send(sendCtx, amqp.NewMessage([]byte("m1-forbidden")), nil)
		sendCancel()

		_ = snd.Close(ctx)
		_ = sess.Close(ctx)
		_ = conn.Close()
		<-done

		mu.Lock()
		gotTransfers := transfers
		gotEchoed := echoedLC
		mu.Unlock()

		if gotEchoed != nil && *gotEchoed != 0 {
			t.Errorf("sender echoed link-credit=%d after FLOW(dc=0, lc=0) with dc_snd=1; want 0", *gotEchoed)
		}
		if err2 == nil || gotTransfers > 1 {
			t.Fatalf("sender transmitted %d message(s) (second Send err=%v) when delivery-limit (0) <= delivery-count (1); AMQP 1.0 §2.6.7 forbids sending more", gotTransfers, err2)
		}
	})
}

// TestGoAMQPLateDispositionAfterDetachKillsSession proves Azure/go-amqp
// violates OASIS AMQP 1.0 Part 2 §2.6.4 ("Detaching And Reattaching A Link"),
// §2.7.6, and §2.8.17 ("Session Error"):
//
//	"Note that in this case the link endpoints MAY still indirectly communicate
//	via the session, as there could still be active deliveries on the link
//	referenced via delivery-id."
//	"unattached-handle: A frame (other than attach) was received referencing a
//	handle which is not currently in use of an attached link."
//
// Session.mux forgets to remove a detached link's entries from
// inputHandleFromDeliveryID on PerformDetach. When an in-flight Disposition for
// that detached link's delivery arrives after Detach, Session.mux ends the
// entire Session with unattached-handle and breaks healthy sibling links.
func TestGoAMQPLateDispositionAfterDetachKillsSession(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in Azure/go-amqp 99c560a (v1.7.0), not reported yet: late Disposition after Detach kills the entire Session with unattached-handle")
	}

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		ln := vnet.MustListen("tcp", "10.0.1.1:5672")
		defer ln.Close()

		detachedB := make(chan struct{})
		releaseDisp := make(chan struct{})
		done := make(chan struct{})

		go func() {
			defer close(done)
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close()

			var writeMu sync.Mutex
			send := func(b []byte) {
				writeMu.Lock()
				_ = goamqpWriteAll(c, b)
				writeMu.Unlock()
			}

			if _, err := goamqpReadProtoHeader(c); err != nil {
				return
			}
			send(goamqpProtoHeader)

			var (
				sessCh         uint16
				nextSrvHandle  uint32
				handleByClient = map[uint32]uint32{}
				heldOnce       bool
			)
			for {
				fr, err := goamqpReadRawFrame(c)
				if err != nil {
					return
				}
				switch fr.desc {
				case goamqpDescOpen:
					send(goamqpFrameOpen("broker", 65536, 65535, 60000))
				case goamqpDescBegin:
					sessCh = fr.channel
					send(goamqpFrameBegin(0, sessCh, 0, 100, 100))
				case goamqpDescAttach:
					name := goamqpMustField[string](fr.fields, 0)
					cliH := goamqpMustField[uint32](fr.fields, 1)
					srvH := nextSrvHandle
					nextSrvHandle++
					handleByClient[cliH] = srvH
					send(goamqpFrameAttachServerReceiver(0, name, srvH, "q"))
					send(goamqpFrameFlow(0, 0, 100, 0, 100, srvH, 0, 10, false))
				case goamqpDescTransfer:
					cliH := goamqpMustField[uint32](fr.fields, 0)
					did := goamqpMustField[uint32](fr.fields, 1)
					if handleByClient[cliH] == 1 && !heldOnce {
						heldOnce = true
						send(goamqpFrameDetach(0, 1, true))
						close(detachedB)
						go func(d uint32) {
							<-releaseDisp
							send(goamqpFrameDisposition(0, true, d, true))
						}(did)
						continue
					}
					send(goamqpFrameDisposition(0, true, did, true))
				case goamqpDescDetach:
					cliH := goamqpMustField[uint32](fr.fields, 0)
					if srvH, ok := handleByClient[cliH]; ok && srvH != 1 {
						send(goamqpFrameDetach(0, srvH, true))
					}
				case goamqpDescEnd:
					send(goamqpFrameEnd(0))
				case goamqpDescClose:
					send(goamqpFrameClose())
					return
				}
			}
		}()

		cliHost := vnet.NewHost("10.0.0.10")
		nc, err := cliHost.DialContext(t.Context(), "tcp", "10.0.1.1:5672")
		if err != nil {
			t.Fatalf("dial: %v", err)
		}

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		conn, err := amqp.NewConn(ctx, nc, nil)
		if err != nil {
			t.Fatalf("NewConn: %v", err)
		}
		defer conn.Close()

		sess, err := conn.NewSession(ctx, nil)
		if err != nil {
			t.Fatalf("NewSession: %v", err)
		}
		defer sess.Close(ctx)

		sndA, err := sess.NewSender(ctx, "qA", nil)
		if err != nil {
			t.Fatalf("NewSender A: %v", err)
		}
		defer sndA.Close(ctx)

		sndB, err := sess.NewSender(ctx, "qB", nil)
		if err != nil {
			t.Fatalf("NewSender B: %v", err)
		}

		if _, err := sndB.SendWithReceipt(ctx, amqp.NewMessage([]byte("from-B")), nil); err != nil {
			t.Fatalf("SendWithReceipt B: %v", err)
		}
		<-detachedB
		time.Sleep(50 * time.Millisecond)

		close(releaseDisp)
		time.Sleep(50 * time.Millisecond)

		if err := sndA.Send(ctx, amqp.NewMessage([]byte("from-A")), nil); err != nil {
			t.Fatalf("healthy sibling link A failed after late Disposition for detached link B: %v", err)
		}
		_ = sndA.Close(ctx)
		_ = sess.Close(ctx)
		_ = conn.Close()
		<-done
	})
}

// TestGoAMQPSASLFragmentedPostAuthProtoHeader proves Azure/go-amqp fails valid
// SASL connection establishment when the peer pipelines the AMQP protocol
// header right after SASLOutcome (OASIS AMQP 1.0 Part 2 §2.4.2) and TCP splits
// that header so 1..7 bytes land in Conn.rxBuf alongside SASLOutcome.
func TestGoAMQPSASLFragmentedPostAuthProtoHeader(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in Azure/go-amqp 99c560a (v1.7.0), not reported yet: Conn.readProtoHeader fails SASL handshake when 1..7 bytes of pipelined post-SASL header land in rxBuf")
	}

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		ln := vnet.MustListen("tcp", "10.0.1.1:5672")
		defer ln.Close()

		stopSrv := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close()

			if _, err := goamqpReadProtoHeader(c); err != nil {
				return
			}
			_ = goamqpWriteAll(c, goamqpSASLProtoHeader)
			_ = goamqpWriteAll(c, goamqpFrameSASLMechanisms("ANONYMOUS"))

			if _, err := goamqpReadRawFrame(c); err != nil {
				return
			}
			outcome := goamqpFrameSASLOutcomeOK()
			part1 := append(append([]byte(nil), outcome...), goamqpProtoHeader[:3]...)
			part2 := goamqpProtoHeader[3:]
			_ = goamqpWriteAll(c, part1)
			select {
			case <-time.After(10 * time.Millisecond):
			case <-stopSrv:
				return
			}
			_ = goamqpWriteAll(c, part2)

			if _, err := goamqpReadProtoHeader(c); err != nil {
				return
			}
			fr, err := goamqpReadRawFrame(c)
			if err != nil || fr.desc != goamqpDescOpen {
				return
			}
			_ = goamqpWriteAll(c, goamqpFrameOpen("broker", 65536, 65535, 60000))
			for {
				fr, err := goamqpReadRawFrame(c)
				if err != nil {
					return
				}
				if fr.desc == goamqpDescClose {
					_ = goamqpWriteAll(c, goamqpFrameClose())
					return
				}
			}
		}()

		cliHost := vnet.NewHost("10.0.0.10")
		nc, err := cliHost.DialContext(t.Context(), "tcp", "10.0.1.1:5672")
		if err != nil {
			close(stopSrv)
			_ = ln.Close()
			<-done
			t.Fatalf("dial: %v", err)
		}

		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		conn, err := amqp.NewConn(ctx, nc, &amqp.ConnOptions{
			SASLType: amqp.SASLTypeAnonymous(),
		})
		if err != nil {
			close(stopSrv)
			<-done
			t.Fatalf("NewConn failed on fragmented pipelined post-SASL AMQP header: %v", err)
		}
		_ = conn.Close()
		close(stopSrv)
		<-done
	})
}
