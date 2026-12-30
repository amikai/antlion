package shifu_test

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lwm2mclient "github.com/edgenesis/shifu/pkg/gateway/lwm2m/client"
	"github.com/edgenesis/shifu/pkg/k8s/api/v1alpha1"
	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/mux"
	coapnet "github.com/plgd-dev/go-coap/v3/net"
	"github.com/plgd-dev/go-coap/v3/options"
	udpServer "github.com/plgd-dev/go-coap/v3/udp/server"
)

// TestLwM2MGatewayClientReconnectNeverReRegistersAfter404 reproduces
// pkg/gateway/lwm2m/client/lwm2m.go:118-137.
//
// Per OMA LwM2M 1.0 §5.3.2, when a Registration Update (POST /rd/<loc>) fails
// with 4.04 Not Found (e.g., server restarted or registration expired), the
// client MUST fall back to a full Register (POST /rd?ep=...). Instead,
// Client.reconnect() opens a new UDP socket and calls c.Update() in an infinite
// backoff loop, NEVER calling c.Register() again.
func TestLwM2MGatewayClientReconnectNeverReRegistersAfter404(t *testing.T) {
	skipUpstreamBug(t, "gateway/lwm2m/client reconnect never falls back to Register after 4.04 Not Found")

	var registerCount atomic.Int32
	var updateCount atomic.Int32
	var serverLostState atomic.Bool

	router := mux.NewRouter()
	_ = router.Handle("/rd", mux.HandlerFunc(func(w mux.ResponseWriter, r *mux.Message) {
		registerCount.Add(1)
		_ = w.SetResponse(codes.Created, message.TextPlain, nil,
			message.Option{ID: message.LocationPath, Value: []byte("rd")},
			message.Option{ID: message.LocationPath, Value: []byte("dev1")},
		)
	}))
	_ = router.Handle("/rd/{id}", mux.HandlerFunc(func(w mux.ResponseWriter, r *mux.Message) {
		if r.Code() == codes.DELETE {
			_ = w.SetResponse(codes.Deleted, message.TextPlain, nil)
			return
		}
		updateCount.Add(1)
		if serverLostState.Load() {
			// Server restarted / registration expired -> OMA LwM2M 4.04 Not Found.
			_ = w.SetResponse(codes.NotFound, message.TextPlain, nil)
			return
		}
		_ = w.SetResponse(codes.Changed, message.TextPlain, nil)
	}))

	coapConn, err := coapnet.NewListenUDP("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen udp: %v", err)
	}
	defer coapConn.Close()
	addr := coapConn.LocalAddr().(*net.UDPAddr).String()

	srv := udpServer.New(options.WithMux(router))
	go func() { _ = srv.Serve(coapConn) }()
	defer srv.Stop()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	secNone := v1alpha1.SecurityModeNone
	cli, err := lwm2mclient.NewClient(ctx, lwm2mclient.Config{
		EndpointName: "gw-client",
		EndpointUrl:  addr,
		Settings: v1alpha1.LwM2MSetting{
			EndpointName:       "gw-client",
			SecurityMode:       &secNone,
			LifeTimeSec:        60,
			UpdateIntervalSec:  1,
			ObserveIntervalSec: 30,
		},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	if err := cli.Start(); err != nil {
		t.Fatalf("cli.Start: %v", err)
	}
	defer cli.CleanUp()

	if registerCount.Load() != 1 {
		t.Fatalf("expected 1 initial Register, got %d", registerCount.Load())
	}

	serverLostState.Store(true)

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if updateCount.Load() >= 1 {
			time.Sleep(300 * time.Millisecond)
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	if updateCount.Load() == 0 {
		t.Fatalf("expected inactivity monitor to attempt Update within 4s")
	}
	if registerCount.Load() < 2 {
		t.Fatalf("after server returned 4.04 Not Found to Update (updateCount=%d), client NEVER fell back to Register (registerCount=%d): "+
			"gateway/lwm2m/client/lwm2m.go:118-137 only calls c.Update() in reconnect() and stays stuck in backoff loop forever",
			updateCount.Load(), registerCount.Load())
	}
}

// TestLwM2MTaskManagerCancelAllTasksDataRace reproduces the unsynchronized map
// iteration in pkg/gateway/lwm2m/client/taskmanager.go:92 under `go test -race`.
// CancelAllTasks iterates m.Tasks without holding m.Lock while AddTask/CancelTask
// mutate m.Tasks under m.Lock.
func TestLwM2MTaskManagerCancelAllTasksDataRace(t *testing.T) {
	skipUpstreamBug(t, "gateway/lwm2m/client TaskManager.CancelAllTasks iterates m.Tasks without lock")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tm := lwm2mclient.NewTaskManager(ctx)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			tm.AddTask("task-a", time.Hour, func() {})
			tm.AddTask("task-b", time.Hour, func() {})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			tm.CancelAllTasks()
		}
	}()
	wg.Wait()
}
