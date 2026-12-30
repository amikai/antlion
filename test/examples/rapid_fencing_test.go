package examples_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"pgregory.net/rapid"
)

const (
	fencedLeaseAddr = "10.0.1.1:9000"
	fencedStoreAddr = "10.0.1.2:9001"
	fencedLeaseTTL  = 10 * time.Second
	fencedRPCLimit  = 2 * time.Second
)

func TestRapidFencedLeaseSafety(t *testing.T) {
	rapid.Check(t, fencedProperty(true, false, nil))
}

func TestRapidShrinksStaleLeaseSchedule(t *testing.T) {
	t.Chdir(t.TempDir())

	var firstFailSteps, shrunkSteps int
	recordFail := func(steps int) {
		if firstFailSteps == 0 {
			firstFailSteps = steps
		}
		shrunkSteps = steps
	}

	capTB := &fencedCaptureTB{name: t.Name()}
	capTB.run(func() {
		rapid.Check(capTB, func(rt *rapid.T) {
			fencedRunBubble(t, rt, func() {
				m := newFencedLeaseMachine(true, true, recordFail)
				defer m.teardown()
				rt.Repeat(rapid.StateMachineActions(m))
			})
		})
	})

	require.True(t, capTB.failed)
	failFiles, err := filepath.Glob(filepath.Join("testdata", "rapid", "*", "*.fail"))
	require.NoError(t, err)
	assert.Len(t, failFiles, 1)
	assert.GreaterOrEqual(t, firstFailSteps, shrunkSteps)
	assert.GreaterOrEqual(t, shrunkSteps, 3)
	assert.LessOrEqual(t, shrunkSteps, 6)
	t.Logf("rapid shrunk failing schedule from %d steps to %d steps", firstFailSteps, shrunkSteps)
}

func FuzzRapidFencedLease(f *testing.F) {
	f.Fuzz(rapid.MakeFuzz(fencedProperty(false, false, nil)))
}

func fencedProperty(useSkip, ignoreFencing bool, onFail func(int)) func(*rapid.T) {
	return func(rt *rapid.T) {
		rapid.SyncTest(rt, func(rt *rapid.T) {
			m := newFencedLeaseMachine(useSkip, ignoreFencing, onFail)
			defer m.teardown()
			rt.Repeat(rapid.StateMachineActions(m))
		})
	}
}

func fencedRunBubble(parent *testing.T, rt *rapid.T, fn func()) {
	type bubbleOutcome struct {
		caught any
		failed bool
	}
	resCh := make(chan bubbleOutcome, 1)
	go func() {
		var out bubbleOutcome
		defer func() {
			if r := recover(); r != nil {
				out.caught = r
				out.failed = rt.Failed()
			}
			resCh <- out
		}()
		synctest.Test(parent, func(*testing.T) {
			defer func() {
				if r := recover(); r != nil {
					out.caught = r
					out.failed = rt.Failed()
				}
			}()
			fn()
		})
	}()
	out := <-resCh
	if out.caught != nil {
		if out.failed {
			panic(out.caught)
		}
		fencedRepanicInvalid(out.caught)
	}
}

func fencedRepanicInvalid(v any) {
	panic(v)
}

type fencedClientState struct {
	id         int
	host       *net.IPAddr
	dialer     *wiretest.Dialer
	token      uint64
	leaseUntil time.Time
	isolated   bool
}

type fencedWriteResult struct {
	accepted bool
	err      error
}

type fencedHeldWrite struct {
	clientIdx int
	token     uint64
	value     string
	done      chan fencedWriteResult
}

type fencedLeaseMachine struct {
	vnet          *wiretest.Net
	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
	storeAddr     net.Addr
	clients       [2]*fencedClientState
	held          *fencedHeldWrite
	storeMu       sync.Mutex
	storeMaxToken uint64
	storeValue    string
	newestToken   uint64
	expectedValue string
	writeSeq      int
	steps         int
	useSkip       bool
	ignoreFencing bool
	onFail        func(int)
}

func newFencedLeaseMachine(useSkip, ignoreFencing bool, onFail func(int)) *fencedLeaseMachine {
	vnet := wiretest.NewNet(1)
	vnet.SetStreamConfig(wiretest.StreamConfig{MinDelay: time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())

	m := &fencedLeaseMachine{
		vnet:          vnet,
		ctx:           ctx,
		cancel:        cancel,
		useSkip:       useSkip,
		ignoreFencing: ignoreFencing,
		onFail:        onFail,
	}
	for i := range m.clients {
		ip := fmt.Sprintf("10.0.0.%d", i+1)
		m.clients[i] = &fencedClientState{
			id:     i,
			host:   &net.IPAddr{IP: net.IPv4(10, 0, 0, byte(i+1))},
			dialer: vnet.Dialer(ip),
		}
	}
	m.startLeaseServer()
	m.storeAddr = m.startStoreServer()
	return m
}

func (m *fencedLeaseMachine) teardown() {
	m.cancel()
	m.vnet.ReleaseAll()
	m.vnet.HealAll()
	_ = m.vnet.Close()
	if m.held != nil {
		<-m.held.done
		m.held = nil
	}
	m.wg.Wait()
	synctest.Wait()
}

func (m *fencedLeaseMachine) startLeaseServer() {
	ln := m.vnet.MustListen("tcp", fencedLeaseAddr)
	var (
		holder  = -1
		expires time.Time
		nextTok uint64
	)
	m.wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			var req [1]byte
			if _, err := io.ReadFull(conn, req[:]); err == nil {
				clientID := int(req[0])
				now := time.Now()
				var resp [9]byte
				if holder == clientID || !now.Before(expires) {
					nextTok++
					holder = clientID
					expires = now.Add(fencedLeaseTTL)
					resp[0] = 1
					binary.BigEndian.PutUint64(resp[1:], nextTok)
				}
				_, _ = conn.Write(resp[:])
			}
			_ = conn.Close()
		}
	})
}

func (m *fencedLeaseMachine) startStoreServer() net.Addr {
	ln := m.vnet.MustListen("tcp", fencedStoreAddr)
	m.wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			var hdr [10]byte
			if _, err := io.ReadFull(conn, hdr[:]); err == nil {
				tok := binary.BigEndian.Uint64(hdr[:8])
				valLen := binary.BigEndian.Uint16(hdr[8:])
				valBuf := make([]byte, valLen)
				if _, err := io.ReadFull(conn, valBuf); err == nil {
					var ack [1]byte
					m.storeMu.Lock()
					if m.ignoreFencing || tok >= m.storeMaxToken {
						m.storeMaxToken = max(m.storeMaxToken, tok)
						m.storeValue = string(valBuf)
						ack[0] = 1
					}
					m.storeMu.Unlock()
					_, _ = conn.Write(ack[:])
				}
			}
			_ = conn.Close()
		}
	})
	return ln.Addr()
}

func (m *fencedLeaseMachine) canWrite(idx int) bool {
	if m.held != nil && m.held.clientIdx == idx {
		return false
	}
	c := m.clients[idx]
	return c.token > 0 && time.Now().Before(c.leaseUntil)
}

func (m *fencedLeaseMachine) skipOrNoop(rt *rapid.T, reason string) bool {
	if m.useSkip {
		rt.Skip(reason)
	}
	return true
}

func (m *fencedLeaseMachine) fail(rt *rapid.T, msg string) {
	if m.onFail != nil {
		m.onFail(m.steps)
	}
	rt.Fatalf("%s", msg)
}

func (m *fencedLeaseMachine) Acquire(rt *rapid.T) {
	idx := rapid.IntRange(0, 1).Draw(rt, "client")
	if m.held != nil && m.held.clientIdx == idx {
		idx = 1 - idx
	}
	m.steps++
	c := m.clients[idx]
	reqSentAt := time.Now()
	granted, tok, err := m.requestLease(c)
	if err != nil {
		return
	}
	if granted {
		c.token = tok
		c.leaseUntil = reqSentAt.Add(fencedLeaseTTL)
	}
}

func (m *fencedLeaseMachine) Write(rt *rapid.T) {
	if !m.canWrite(0) && !m.canWrite(1) && m.skipOrNoop(rt, "no active lease holder") {
		return
	}
	idx := rapid.IntRange(0, 1).Draw(rt, "client")
	if !m.canWrite(idx) {
		idx = 1 - idx
	}
	m.steps++
	c := m.clients[idx]
	m.writeSeq++
	val := fmt.Sprintf("c%d-t%d-w%d", c.id, c.token, m.writeSeq)
	accepted, err := m.sendWrite(c.dialer, fencedRPCLimit, c.token, val)
	if err != nil {
		return
	}
	if accepted && c.token >= m.newestToken {
		m.newestToken = c.token
		m.expectedValue = val
	}
}

func (m *fencedLeaseMachine) HoldWrite(rt *rapid.T) {
	can0 := m.canWrite(0) && !m.clients[0].isolated
	can1 := m.canWrite(1) && !m.clients[1].isolated
	if (m.held != nil || (!can0 && !can1)) && m.skipOrNoop(rt, "cannot hold write") {
		return
	}
	idx := rapid.IntRange(0, 1).Draw(rt, "client")
	if !(m.canWrite(idx) && !m.clients[idx].isolated) {
		idx = 1 - idx
	}
	m.steps++
	c := m.clients[idx]
	m.writeSeq++
	val := fmt.Sprintf("c%d-t%d-w%d", c.id, c.token, m.writeSeq)
	tok := c.token

	m.vnet.Hold(c.host, m.storeAddr)
	done := make(chan fencedWriteResult, 1)
	m.held = &fencedHeldWrite{
		clientIdx: idx,
		token:     tok,
		value:     val,
		done:      done,
	}
	go func() {
		accepted, err := m.sendWrite(c.dialer, 0, tok, val)
		done <- fencedWriteResult{accepted: accepted, err: err}
	}()
	synctest.Wait()
}

func (m *fencedLeaseMachine) ReleaseHeld(rt *rapid.T) {
	if m.held == nil && m.skipOrNoop(rt, "no held write") {
		return
	}
	m.steps++
	h := m.held
	m.held = nil
	m.vnet.Release(m.clients[h.clientIdx].host, m.storeAddr)
	res := <-h.done
	if res.err == nil && res.accepted && h.token >= m.newestToken {
		m.newestToken = h.token
		m.expectedValue = h.value
	}
}

func (m *fencedLeaseMachine) AdvanceClock(rt *rapid.T) {
	d := rapid.SampledFrom([]time.Duration{
		12 * time.Second,
		2 * time.Second,
		5 * time.Second,
	}).Draw(rt, "delta")
	m.steps++
	time.Sleep(d)
	synctest.Wait()
}

func (m *fencedLeaseMachine) PartitionAndHeal(rt *rapid.T) {
	isolate := rapid.Bool().Draw(rt, "isolate")
	idx := rapid.IntRange(0, 1).Draw(rt, "client")
	if !isolate {
		if !m.clients[0].isolated && !m.clients[1].isolated {
			return
		}
		m.steps++
		m.vnet.HealAll()
		for _, cl := range m.clients {
			cl.isolated = false
		}
		return
	}
	c := m.clients[idx]
	if c.isolated || (m.held != nil && m.held.clientIdx == idx) {
		return
	}
	m.steps++
	m.vnet.Isolate(c.host)
	c.isolated = true
}

func (m *fencedLeaseMachine) Check(rt *rapid.T) {
	synctest.Wait()
	m.storeMu.Lock()
	maxTok := m.storeMaxToken
	val := m.storeValue
	m.storeMu.Unlock()
	if maxTok < m.newestToken {
		m.fail(rt, "store max token regressed below committed token")
		return
	}
	if val != m.expectedValue {
		m.fail(rt, "stale write overwrote value committed by higher fencing token")
	}
}

func (m *fencedLeaseMachine) requestLease(c *fencedClientState) (bool, uint64, error) {
	ctx, cancel := context.WithTimeout(m.ctx, fencedRPCLimit)
	defer cancel()
	conn, err := c.dialer.DialContext(ctx, "tcp", fencedLeaseAddr)
	if err != nil {
		return false, 0, err
	}
	defer conn.Close()
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
	if _, err := conn.Write([]byte{byte(c.id)}); err != nil {
		return false, 0, err
	}
	var resp [9]byte
	if _, err := io.ReadFull(conn, resp[:]); err != nil {
		return false, 0, err
	}
	return resp[0] == 1, binary.BigEndian.Uint64(resp[1:]), nil
}

func (m *fencedLeaseMachine) sendWrite(dialer *wiretest.Dialer, timeout time.Duration, token uint64, val string) (bool, error) {
	ctx := m.ctx
	var cancel context.CancelFunc
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(m.ctx, timeout)
		defer cancel()
	}
	conn, err := dialer.DialContext(ctx, "tcp", fencedStoreAddr)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	}
	buf := make([]byte, 10+len(val))
	binary.BigEndian.PutUint64(buf[:8], token)
	binary.BigEndian.PutUint16(buf[8:10], uint16(len(val)))
	copy(buf[10:], val)
	if _, err := conn.Write(buf); err != nil {
		return false, err
	}
	var ack [1]byte
	if _, err := io.ReadFull(conn, ack[:]); err != nil {
		return false, err
	}
	return ack[0] == 1, nil
}

type fencedStop struct{}

type fencedCaptureTB struct {
	name   string
	failed bool
}

func (c *fencedCaptureTB) run(fn func()) {
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(fencedStop); !ok {
				panic(r)
			}
		}
	}()
	fn()
}

func (c *fencedCaptureTB) Helper()               {}
func (c *fencedCaptureTB) Name() string          { return c.name }
func (c *fencedCaptureTB) Logf(string, ...any)   {}
func (c *fencedCaptureTB) Log(...any)            {}
func (c *fencedCaptureTB) Skipf(string, ...any)  { panic(fencedStop{}) }
func (c *fencedCaptureTB) Skip(...any)           { panic(fencedStop{}) }
func (c *fencedCaptureTB) SkipNow()              { panic(fencedStop{}) }
func (c *fencedCaptureTB) Errorf(string, ...any) { c.failed = true }
func (c *fencedCaptureTB) Error(...any)          { c.failed = true }
func (c *fencedCaptureTB) Fatalf(string, ...any) { c.failed = true; panic(fencedStop{}) }
func (c *fencedCaptureTB) Fatal(...any)          { c.failed = true; panic(fencedStop{}) }
func (c *fencedCaptureTB) FailNow()              { c.failed = true; panic(fencedStop{}) }
func (c *fencedCaptureTB) Fail()                 { c.failed = true }
func (c *fencedCaptureTB) Failed() bool          { return c.failed }
