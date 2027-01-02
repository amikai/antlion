package xds_test

import (
	"context"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	core "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	endpoint "github.com/envoyproxy/go-control-plane/envoy/config/endpoint/v3"
	discovery "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	endpointservice "github.com/envoyproxy/go-control-plane/envoy/service/endpoint/v3"
	"github.com/envoyproxy/go-control-plane/pkg/cache/types"
	"github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	client "github.com/envoyproxy/go-control-plane/pkg/client/sotw/v3"
	"github.com/envoyproxy/go-control-plane/pkg/resource/v3"
	"github.com/envoyproxy/go-control-plane/pkg/server/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func grpcDialer(host *wiretest.Host) func(context.Context, string) (net.Conn, error) {
	return func(ctx context.Context, addr string) (net.Conn, error) {
		return host.DialContext(ctx, "tcp", addr)
	}
}

func makeEndpointSnapshot(t *testing.T, version string, names ...string) *cache.Snapshot {
	t.Helper()
	res := make([]types.Resource, 0, len(names))
	for _, name := range names {
		res = append(res, &endpoint.ClusterLoadAssignment{
			ClusterName: name,
			Policy: &endpoint.ClusterLoadAssignment_Policy{
				DropOverloads: []*endpoint.ClusterLoadAssignment_Policy_DropOverload{
					{Category: version},
				},
			},
		})
	}
	snap, err := cache.NewSnapshot(version, map[resource.Type][]types.Resource{
		resource.EndpointType: res,
	})
	if err != nil {
		t.Fatalf("NewSnapshot(%s): %v", version, err)
	}
	return snap
}

// Envoy xDS protocol spec (Incremental/Delta xDS, xds_protocol.rst):
// After a client unsubscribes from a resource via resource_names_unsubscribe,
// the server must not push stale updates for the superseded watch or restore
// the unsubscribed resource into its returned-resource tracking map.
//
// In pkg/server/delta/v3/server.go (v0.15.0), processDelta drains
// deltaMuxedResponses via processAll() before OnStreamDeltaRequest and
// watch.Cancel(). A concurrent SetSnapshot landing in that window queues a
// DeltaResponse that survives watch.Cancel(), sends the unsubscribed resource,
// calls SetReturnedResources on it, and emits a spurious removed_resources
// entry on the next ACK.
func TestGoControlPlaneDeltaStaleResponseSurvivesCancel(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in envoyproxy/go-control-plane v0.15.0 (https://github.com/envoyproxy/go-control-plane/issues/1648): stale queued DeltaResponse survives watch.Cancel(), sending unsubscribed resources and emitting spurious removed_resources on ACK")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	vnet := wiretest.NewNet(1)
	defer vnet.Close()

	var srvConn atomic.Pointer[wiretest.StreamConn]
	vnet.AddConnHook(wiretest.ConnHook{
		OnAccept: func(info wiretest.ConnInfo) {
			srvConn.Store(info.Conn)
		},
	})

	const srvAddr = "10.0.1.1:18000"
	ln := vnet.MustListen("tcp", srvAddr)
	defer ln.Close()

	node := &core.Node{Id: "node-1"}
	snapCache := cache.NewSnapshotCache(false, cache.IDHash{}, nil)
	if err := snapCache.SetSnapshot(ctx, node.Id, makeEndpointSnapshot(t, "v1", "ep-1")); err != nil {
		t.Fatalf("SetSnapshot v1: %v", err)
	}

	var reqCount atomic.Int32
	staleProcessed := make(chan struct{}, 1)
	ackSent := make(chan struct{}, 1)
	stalled := make(chan struct{}, 1)

	callbacks := server.CallbackFuncs{
		StreamDeltaRequestFunc: func(cbCtx context.Context, _ int64, _ *discovery.DeltaDiscoveryRequest) error {
			n := reqCount.Add(1)
			if n == 3 {
				// Stall the server's outbound TCP stream via wiretest so the
				// stale response cannot reach the client until released.
				if sc := srvConn.Load(); sc != nil {
					sc.Stall(wiretest.DirOutbound, true)
					select {
					case stalled <- struct{}{}:
					default:
					}
				}
				// Concurrent SetSnapshot completes between processAll() and
				// watch.Cancel() while processing the unsubscribe request.
				done := make(chan error, 1)
				go func() {
					done <- snapCache.SetSnapshot(cbCtx, node.Id, makeEndpointSnapshot(t, "v2", "ep-1"))
				}()
				if err := <-done; err != nil {
					return err
				}
			}
			if n == 4 {
				close(ackSent)
			}
			return nil
		},
		StreamDeltaResponseFunc: func(_ context.Context, _ int64, _ *discovery.DeltaDiscoveryRequest, resp *discovery.DeltaDiscoveryResponse) {
			if len(resp.Resources) == 1 && resp.Resources[0].Name == "ep-1" && resp.SystemVersionInfo == "v2" {
				select {
				case staleProcessed <- struct{}{}:
				default:
				}
			}
		},
	}

	xdsSrv := server.NewServer(ctx, snapCache, callbacks)
	gs := grpc.NewServer()
	endpointservice.RegisterEndpointDiscoveryServiceServer(gs, xdsSrv)
	go gs.Serve(ln)
	defer gs.Stop()

	cliHost := vnet.NewHost("10.0.0.10")
	conn, err := grpc.NewClient(
		"passthrough:///"+srvAddr,
		grpc.WithContextDialer(grpcDialer(cliHost)),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()
	defer func() {
		if sc := srvConn.Load(); sc != nil {
			sc.Stall(wiretest.DirOutbound, false)
		}
	}()

	stream, err := endpointservice.NewEndpointDiscoveryServiceClient(conn).DeltaEndpoints(ctx)
	if err != nil {
		t.Fatalf("DeltaEndpoints: %v", err)
	}

	// 1. Subscribe to ep-1 and receive v1.
	if err := stream.Send(&discovery.DeltaDiscoveryRequest{
		Node:                   node,
		ResourceNamesSubscribe: []string{"ep-1"},
	}); err != nil {
		t.Fatalf("Send subscribe ep-1: %v", err)
	}
	resp1, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv v1: %v", err)
	}
	if len(resp1.Resources) != 1 || resp1.Resources[0].Name != "ep-1" {
		t.Fatalf("expected initial ep-1, got resources=%v", resp1.Resources)
	}

	// 2. ACK v1 so the server registers an open delta watch for ep-1.
	if err := stream.Send(&discovery.DeltaDiscoveryRequest{
		Node:          node,
		ResponseNonce: resp1.Nonce,
	}); err != nil {
		t.Fatalf("Send ACK v1: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if info := snapCache.GetStatusInfo(node.Id); info != nil && info.GetNumDeltaWatches() == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}

	// 3. Unsubscribe from ep-1 and subscribe to ep-2 (not yet in snapshot).
	if err := stream.Send(&discovery.DeltaDiscoveryRequest{
		Node:                     node,
		ResourceNamesSubscribe:   []string{"ep-2"},
		ResourceNamesUnsubscribe: []string{"ep-1"},
	}); err != nil {
		t.Fatalf("Send unsubscribe ep-1: %v", err)
	}

	// Wait until the server has stalled outbound writes and applied v2.
	select {
	case <-stalled:
	case <-ctx.Done():
		t.Fatalf("timed out waiting for outbound stall: %v", ctx.Err())
	}

	type recvResult struct {
		resp *discovery.DeltaDiscoveryResponse
		err  error
	}
	recvCh := make(chan recvResult, 1)
	go func() {
		r, err := stream.Recv()
		recvCh <- recvResult{resp: r, err: err}
	}()

	// Verify wiretest actually held outbound traffic before releasing.
	select {
	case res := <-recvCh:
		t.Fatalf("expected outbound stall to block response, got resp=%v err=%v", res.resp, res.err)
	case <-time.After(30 * time.Millisecond):
	}
	if sc := srvConn.Load(); sc != nil {
		sc.Stall(wiretest.DirOutbound, false)
	}

	// Check whether the stale ep-1@v2 response is delivered after unsubscribe.
	select {
	case res := <-recvCh:
		if res.err != nil {
			t.Fatalf("Recv after unstall: %v", res.err)
		}
		stale := res.resp
		var got []string
		for _, r := range stale.Resources {
			got = append(got, r.Name)
		}
		// Wait until process() finishes SetReturnedResources for the stale response.
		<-staleProcessed
		// 4. ACK the stale response as a compliant Delta xDS client does; the
		// corrupted returnedResources map causes an immediate spurious removal.
		if err := stream.Send(&discovery.DeltaDiscoveryRequest{
			Node:          node,
			ResponseNonce: stale.Nonce,
		}); err != nil {
			t.Fatalf("Send ACK stale: %v", err)
		}
		<-ackSent
		next, err := stream.Recv()
		if err != nil {
			t.Fatalf("Recv after ACK stale: %v", err)
		}
		t.Fatalf("received stale response after unsubscribing from ep-1: resources=%v removed=%v; ACK of stale response triggered spurious response: resources=%v removed=%v",
			got, stale.RemovedResources, next.Resources, next.RemovedResources)
	case <-time.After(150 * time.Millisecond):
	}

	// 5. Verify v3 delivers ep-2 cleanly with no spurious removal of ep-1.
	if err := snapCache.SetSnapshot(ctx, node.Id, makeEndpointSnapshot(t, "v3", "ep-1", "ep-2")); err != nil {
		t.Fatalf("SetSnapshot v3: %v", err)
	}
	res := <-recvCh
	if res.err != nil {
		t.Fatalf("Recv v3: %v", res.err)
	}
	if len(res.resp.Resources) != 1 || res.resp.Resources[0].Name != "ep-2" || len(res.resp.RemovedResources) != 0 {
		t.Fatalf("unexpected v3 response: resources=%v removed=%v", res.resp.Resources, res.resp.RemovedResources)
	}
}

type recordingADS struct {
	discovery.UnimplementedAggregatedDiscoveryServiceServer
	streams   atomic.Int32
	reqs      chan *discovery.DiscoveryRequest
	onNackRec func()
}

func (s *recordingADS) StreamAggregatedResources(str discovery.AggregatedDiscoveryService_StreamAggregatedResourcesServer) error {
	streamNum := s.streams.Add(1)
	req, err := str.Recv()
	if err != nil {
		return err
	}
	s.reqs <- req

	if streamNum == 1 {
		if err := str.Send(&discovery.DiscoveryResponse{
			VersionInfo: "v1",
			Nonce:       "nonce-from-stream-1",
			TypeUrl:     resource.ClusterType,
		}); err != nil {
			return err
		}
		nack, err := str.Recv()
		if err != nil {
			return err
		}
		s.reqs <- nack
		if s.onNackRec != nil {
			s.onNackRec()
		}
		return nil
	}
	return nil
}

// Envoy xDS protocol spec (xds_protocol.rst):
// "Note that the nonce is valid only in the context of an individual xDS
// stream; it does not survive stream restarts."
//
// pkg/client/sotw/v3 GoDoc:
//   - ADSClient.Nack: "Nack acknowledge the invalidity of the last received
//     response to management server."
//   - IsConnError: "In this case the gRPC connection with the server should be
//     re initialized with the ADSClient.InitConnect method."
//
// InitConnect unconditionally calls c.Ack() without clearing
// c.lastReceivedResponse, so after Nack() and a stream reset it promotes the
// rejected response to lastAckedResponse and replays the dead stream's nonce.
func TestGoControlPlaneADSClientInitConnectPromotesNackAndStaleNonce(t *testing.T) {
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in envoyproxy/go-control-plane v0.15.0 (to be reported): ADSClient.InitConnect calls Ack() on reconnect, promoting a NACKed response and replaying the dead stream's response_nonce")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	vnet := wiretest.NewNet(1)
	defer vnet.Close()

	var (
		acceptSeq   atomic.Int32
		stream1Conn atomic.Pointer[wiretest.StreamConn]
	)
	vnet.AddConnHook(wiretest.ConnHook{
		OnAccept: func(info wiretest.ConnInfo) {
			if acceptSeq.Add(1) == 1 {
				stream1Conn.Store(info.Conn)
			}
		},
	})

	const srvAddr = "10.0.1.1:18000"
	ln := vnet.MustListen("tcp", srvAddr)
	defer ln.Close()

	srv := &recordingADS{
		reqs: make(chan *discovery.DiscoveryRequest, 8),
		onNackRec: func() {
			if sc := stream1Conn.Load(); sc != nil {
				_ = sc.Reset()
			}
		},
	}
	gs := grpc.NewServer()
	discovery.RegisterAggregatedDiscoveryServiceServer(gs, srv)
	go gs.Serve(ln)
	defer gs.Stop()

	cliHost := vnet.NewHost("10.0.0.10")
	conn, err := grpc.NewClient(
		"passthrough:///"+srvAddr,
		grpc.WithContextDialer(grpcDialer(cliHost)),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer conn.Close()

	c := client.NewADSClient(ctx, &core.Node{Id: "node-1"}, resource.ClusterType)

	// Stream 1: connect, fetch v1, NACK it.
	if err := c.InitConnect(conn); err != nil {
		t.Fatalf("InitConnect #1: %v", err)
	}
	initReq1 := <-srv.reqs
	if initReq1.VersionInfo != "" || initReq1.ResponseNonce != "" {
		t.Fatalf("unexpected initial request #1: version=%q nonce=%q", initReq1.VersionInfo, initReq1.ResponseNonce)
	}
	if _, err := c.Fetch(); err != nil {
		t.Fatalf("Fetch #1: %v", err)
	}
	if err := c.Nack("invalid cluster config"); err != nil {
		t.Fatalf("Nack: %v", err)
	}
	nackReq := <-srv.reqs
	if nackReq.VersionInfo != "" || nackReq.ResponseNonce != "nonce-from-stream-1" || nackReq.ErrorDetail == nil {
		t.Fatalf("unexpected NACK: version=%q nonce=%q err=%v", nackReq.VersionInfo, nackReq.ResponseNonce, nackReq.ErrorDetail)
	}

	// Confirm the wiretest TCP RST surfaces as a reconnectable error.
	if _, err := c.Fetch(); !client.IsConnError(err) {
		t.Fatalf("expected IsConnError(err) after TCP reset, got %v", err)
	}

	// Stream 2: reconnect via InitConnect as IsConnError GoDoc directs.
	if err := c.InitConnect(conn); err != nil {
		t.Fatalf("InitConnect #2: %v", err)
	}
	initReq2 := <-srv.reqs
	if initReq2.VersionInfo != "" || initReq2.ResponseNonce != "" {
		t.Fatalf("reconnect InitConnect sent version_info=%q (acked NACKed v1!) and response_nonce=%q (stale nonce from stream 1!)",
			initReq2.VersionInfo, initReq2.ResponseNonce)
	}
}
