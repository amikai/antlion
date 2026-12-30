package examples_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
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
	rapid.Check(t, fencedProperty)
}

func FuzzRapidFencedLease(f *testing.F) {
	f.Fuzz(rapid.MakeFuzz(fencedProperty))
}

func fencedProperty(rt *rapid.T) {
	rapid.SyncTest(rt, func(rt *rapid.T) {
		m := newFencedMachine(false)
		defer m.teardown()
		rt.Repeat(rapid.StateMachineActions(m))
	})
}

func TestFencedLeaseRejectsHeldStaleWrite(t *testing.T) {
	for _, tt := range []struct {
		name          string
		ignoreFencing bool
	}{
		{"fenced", false},
		{"unfenced", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newFencedMachine(tt.ignoreFencing)
				defer m.teardown()

				m.acquire(0)
				m.holdWrite(0)
				time.Sleep(fencedLeaseTTL + 2*time.Second)
				m.acquire(1)
				require.Equal(t, uint64(2), m.clients[1].token)
				m.write(1)
				m.releaseHeld()

				if tt.ignoreFencing {
					assert.ErrorContains(t, m.check(), "stale write")
				} else {
					assert.NoError(t, m.check())
				}
			})
		})
	}
}

type fencedLeaseReq struct{ Client int }

type fencedLeaseResp struct {
	Granted bool
	Token   uint64
}

type fencedWriteReq struct {
	Token uint64
	Value string
}

type fencedWriteResp struct{ Accepted bool }

type fencedClient struct {
	dialer     *wiretest.Dialer
	token      uint64
	leaseUntil time.Time
	isolated   bool
}

type fencedHeld struct {
	client int
	req    fencedWriteReq
	done   chan *fencedWriteResp
}

type fencedMachine struct {
	vnet      *wiretest.Net
	ctx       context.Context
	cancel    context.CancelFunc
	servers   sync.WaitGroup
	storeAddr net.Addr
	clients   [2]*fencedClient
	held      *fencedHeld
	writes    int

	mu            sync.Mutex
	ignoreFencing bool
	storeToken    uint64
	storeValue    string

	wantToken uint64
	wantValue string
}

func newFencedMachine(ignoreFencing bool) *fencedMachine {
	vnet := wiretest.NewNet(1)
	vnet.SetStreamConfig(wiretest.StreamConfig{MinDelay: time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	m := &fencedMachine{vnet: vnet, ctx: ctx, cancel: cancel, ignoreFencing: ignoreFencing}
	for i := range m.clients {
		m.clients[i] = &fencedClient{dialer: vnet.Dialer(fmt.Sprintf("10.0.0.%d", i+1))}
	}

	var holder int
	var expires time.Time
	var lastToken uint64
	fencedServe(&m.servers, vnet.MustListen("tcp", fencedLeaseAddr), func(req fencedLeaseReq) fencedLeaseResp {
		m.mu.Lock()
		defer m.mu.Unlock()
		now := time.Now()
		if holder != req.Client && now.Before(expires) {
			return fencedLeaseResp{}
		}
		lastToken++
		holder, expires = req.Client, now.Add(fencedLeaseTTL)
		return fencedLeaseResp{Granted: true, Token: lastToken}
	})

	store := vnet.MustListen("tcp", fencedStoreAddr)
	m.storeAddr = store.Addr()
	fencedServe(&m.servers, store, func(req fencedWriteReq) fencedWriteResp {
		m.mu.Lock()
		defer m.mu.Unlock()
		if !m.ignoreFencing && req.Token < m.storeToken {
			return fencedWriteResp{}
		}
		m.storeToken = max(m.storeToken, req.Token)
		m.storeValue = req.Value
		return fencedWriteResp{Accepted: true}
	})
	return m
}

func (m *fencedMachine) teardown() {
	m.cancel()
	m.vnet.ReleaseAll()
	if m.held != nil {
		<-m.held.done
	}
	_ = m.vnet.Close()
	m.servers.Wait()
}

func (m *fencedMachine) Acquire(t *rapid.T) {
	m.acquire(rapid.IntRange(0, 1).Draw(t, "client"))
}

func (m *fencedMachine) Write(t *rapid.T) {
	if c, ok := m.pick(t, m.canWrite); ok {
		m.write(c)
	}
}

func (m *fencedMachine) HoldWrite(t *rapid.T) {
	if m.held != nil {
		return
	}
	if c, ok := m.pick(t, func(i int) bool { return m.canWrite(i) && !m.clients[i].isolated }); ok {
		m.holdWrite(c)
	}
}

func (m *fencedMachine) ReleaseHeld(*rapid.T) {
	if m.held != nil {
		m.releaseHeld()
	}
}

func (m *fencedMachine) AdvanceClock(t *rapid.T) {
	time.Sleep(rapid.SampledFrom([]time.Duration{12 * time.Second, 2 * time.Second, 5 * time.Second}).Draw(t, "delta"))
}

func (m *fencedMachine) Isolate(t *rapid.T) {
	c, ok := m.pick(t, func(i int) bool {
		return !m.clients[i].isolated && (m.held == nil || m.held.client != i)
	})
	if ok {
		m.vnet.Isolate(m.clients[c].dialer.Addr())
		m.clients[c].isolated = true
	}
}

func (m *fencedMachine) Heal(*rapid.T) {
	m.vnet.HealAll()
	for _, c := range m.clients {
		c.isolated = false
	}
}

func (m *fencedMachine) Check(t *rapid.T) {
	if err := m.check(); err != nil {
		t.Fatal(err)
	}
}

func (m *fencedMachine) pick(t *rapid.T, ok func(int) bool) (int, bool) {
	var eligible []int
	for i := range m.clients {
		if ok(i) {
			eligible = append(eligible, i)
		}
	}
	if len(eligible) == 0 {
		return 0, false
	}
	return rapid.SampledFrom(eligible).Draw(t, "client"), true
}

func (m *fencedMachine) canWrite(i int) bool {
	c := m.clients[i]
	return c.token > 0 && time.Now().Before(c.leaseUntil) && (m.held == nil || m.held.client != i)
}

func (m *fencedMachine) acquire(i int) {
	c := m.clients[i]
	sent := time.Now()
	ctx, cancel := context.WithTimeout(m.ctx, fencedRPCLimit)
	defer cancel()
	resp, err := fencedCall[fencedLeaseResp](ctx, c.dialer, fencedLeaseAddr, fencedLeaseReq{Client: i})
	if err == nil && resp.Granted {
		c.token, c.leaseUntil = resp.Token, sent.Add(fencedLeaseTTL)
	}
}

func (m *fencedMachine) nextWrite(i int) fencedWriteReq {
	m.writes++
	return fencedWriteReq{Token: m.clients[i].token, Value: fmt.Sprintf("client%d-write%d", i, m.writes)}
}

func (m *fencedMachine) write(i int) {
	req := m.nextWrite(i)
	ctx, cancel := context.WithTimeout(m.ctx, fencedRPCLimit)
	defer cancel()
	resp, err := fencedCall[fencedWriteResp](ctx, m.clients[i].dialer, fencedStoreAddr, req)
	if err == nil {
		m.record(req, resp)
	}
}

func (m *fencedMachine) holdWrite(i int) {
	c := m.clients[i]
	h := &fencedHeld{client: i, req: m.nextWrite(i), done: make(chan *fencedWriteResp, 1)}
	m.held = h
	m.vnet.Hold(c.dialer.Addr(), m.storeAddr)
	go func() {
		resp, err := fencedCall[fencedWriteResp](m.ctx, c.dialer, fencedStoreAddr, h.req)
		if err != nil {
			h.done <- nil
			return
		}
		h.done <- &resp
	}()
	synctest.Wait()
}

func (m *fencedMachine) releaseHeld() {
	h := m.held
	m.held = nil
	m.vnet.Release(m.clients[h.client].dialer.Addr(), m.storeAddr)
	if resp := <-h.done; resp != nil {
		m.record(h.req, *resp)
	}
}

func (m *fencedMachine) record(req fencedWriteReq, resp fencedWriteResp) {
	if resp.Accepted && req.Token >= m.wantToken {
		m.wantToken, m.wantValue = req.Token, req.Value
	}
}

func (m *fencedMachine) check() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.storeValue != m.wantValue {
		return fmt.Errorf("stale write: store holds %q, want %q from token %d", m.storeValue, m.wantValue, m.wantToken)
	}
	return nil
}

func fencedServe[Req, Resp any](wg *sync.WaitGroup, ln net.Listener, handle func(Req) Resp) {
	wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Go(func() {
				defer conn.Close()
				var req Req
				if json.NewDecoder(conn).Decode(&req) == nil {
					_ = json.NewEncoder(conn).Encode(handle(req))
				}
			})
		}
	})
}

func fencedCall[Resp any](ctx context.Context, d *wiretest.Dialer, addr string, req any) (Resp, error) {
	var resp Resp
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return resp, err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if err := json.NewEncoder(conn).Encode(req); err != nil {
		return resp, err
	}
	err = json.NewDecoder(conn).Decode(&resp)
	return resp, err
}
