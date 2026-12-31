package evcc_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/amikai/antlion/modbustest"
	"github.com/evcc-io/evcc/util/modbus"
)

func newLocalHTTPServer(t *testing.T, h http.Handler) *httptest.Server {
	t.Helper()
	return httptest.NewServer(h)
}

// TestModbusSharedConnectionTimeoutDataRace proves that calling Settings.Connection
// (or conn.Timeout / conn.ConnectDelay) for a second slave ID on an already-active
// shared Modbus TCP connection mutates tcpTransporter.Timeout under meterConnection.mu,
// racing with tcpTransporter.Send reading mb.Timeout under tcpTransporter.mu.
func TestModbusSharedConnectionTimeoutDataRace(t *testing.T) {
	skipUpstreamBug(t, "util/modbus setTimeout races with concurrent tcpTransporter.Send")

	srv := modbustest.NewServer(t)
	srv.Unit(1).SetHoldingRegisters(0, 100)
	srv.Unit(2).SetHoldingRegisters(0, 200)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	conn1, err := modbus.Settings{
		URI:     srv.Addr,
		ID:      1,
		Timeout: 2 * time.Second,
	}.Connection(ctx)
	if err != nil {
		t.Fatalf("conn1: %v", err)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = conn1.ReadHoldingRegisters(0, 1)
			}
		}
	}()

	// Concurrently register slave 2 with a larger timeout on the shared physical connection.
	for i := range 20 {
		_, err := modbus.Settings{
			URI:     srv.Addr,
			ID:      2,
			Timeout: time.Duration(3+i) * time.Second,
		}.Connection(ctx)
		if err != nil {
			t.Fatalf("conn2: %v", err)
		}
		time.Sleep(time.Millisecond)
	}

	close(stop)
	wg.Wait()
}

// TestModbusSharedConnectionTimeoutShrinksDefault proves that meterConnection.timeout
// starts at 0 instead of the underlying handler's default (3s). When slave 1 uses the
// default timeout (Timeout: 0 -> 3s) and slave 2 shares the same physical connection
// with Timeout: 100ms, setTimeout(100ms) sees 100ms > 0 and SHRINKS the shared
// connection's timeout from 3s down to 100ms, breaking slave 1's reads that take 250ms!
func TestModbusSharedConnectionTimeoutShrinksDefault(t *testing.T) {
	skipUpstreamBug(t, "util/modbus setTimeout shrinks default 3s timeout when second slave sets smaller value")

	srv := modbustest.NewServer(t)
	srv.Unit(1).SetHoldingRegisters(0, 1234)
	srv.Unit(2).SetHoldingRegisters(0, 5678)
	// Device responds in 250ms — well within the 3s default Modbus TCP timeout.
	srv.SetDelay(250 * time.Millisecond)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// Slave 1 uses default timeout (Timeout: 0 => handler default 3s).
	conn1, err := modbus.Settings{
		URI: srv.Addr,
		ID:  1,
	}.Connection(ctx)
	if err != nil {
		t.Fatalf("conn1: %v", err)
	}

	// Verify slave 1 succeeds with its default 3s timeout.
	if _, err := conn1.ReadHoldingRegisters(0, 1); err != nil {
		t.Fatalf("conn1 initial read should succeed within 3s default timeout, got: %v", err)
	}

	// Slave 2 joins the same shared physical connection requesting a 100ms timeout.
	// Per meterConnection.setTimeout godoc ("applies the timeout if larger than the
	// current value"), this must NOT reduce the shared timeout below slave 1's 3s default.
	_, err = modbus.Settings{
		URI:     srv.Addr,
		ID:      2,
		Timeout: 100 * time.Millisecond,
	}.Connection(ctx)
	if err != nil {
		t.Fatalf("conn2: %v", err)
	}

	// Slave 1's next read (250ms) now FAILS with i/o timeout because setTimeout shrank
	// the shared handler timeout from 3s down to 100ms!
	if _, err := conn1.ReadHoldingRegisters(0, 1); err != nil {
		t.Fatalf("slave 1 read broke after slave 2 set smaller timeout (100ms shrank 3s default): %v", err)
	}
}
