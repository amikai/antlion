package etcd_test

import (
	"bytes"
	"cmp"
	"context"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

const serverAddr = "10.0.1.1:2379"

// etcdServer is an etcd with one member. It keeps every revision in memory and
// carries out the requests of the tests in this directory: reads and writes
// with options, transactions, compaction, watches and leases. Leases expire
// when they are not renewed. Range ignores every sort order except that of the
// creation revision.
type etcdServer struct {
	pb.UnimplementedKVServer
	pb.UnimplementedLeaseServer
	pb.UnimplementedWatchServer

	mu          sync.Mutex
	rev         int64
	compacted   int64
	nextLeaseID int64
	events      []*mvccpb.Event // one per change, in the order of the revisions
	keys        map[string]*mvccpb.KeyValue
	leases      map[int64]*serverLease
	changed     chan struct{} // closed and replaced at every change
}

type serverLease struct {
	ttl    int64
	expiry *time.Timer
}

// startServer serves etcd on ln until stop is called.
func startServer(ln net.Listener) (stop func()) {
	srv := &etcdServer{
		rev:     1,
		keys:    make(map[string]*mvccpb.KeyValue),
		leases:  make(map[int64]*serverLease),
		changed: make(chan struct{}),
	}
	gs := grpc.NewServer()
	pb.RegisterKVServer(gs, srv)
	pb.RegisterLeaseServer(gs, srv)
	pb.RegisterWatchServer(gs, srv)
	go gs.Serve(ln)
	return func() {
		gs.Stop()
		srv.mu.Lock()
		defer srv.mu.Unlock()
		for _, l := range srv.leases {
			l.expiry.Stop()
		}
	}
}

func (s *etcdServer) header() *pb.ResponseHeader {
	return &pb.ResponseHeader{ClusterId: 1, MemberId: 1, Revision: s.rev, RaftTerm: 1}
}

func inRange(key, begin, end []byte) bool {
	switch {
	case len(end) == 0:
		return bytes.Equal(key, begin)
	case len(end) == 1 && end[0] == 0:
		return bytes.Compare(key, begin) >= 0
	default:
		return bytes.Compare(key, begin) >= 0 && bytes.Compare(key, end) < 0
	}
}

func (s *etcdServer) get(r *pb.RangeRequest) *pb.RangeResponse {
	var kvs []*mvccpb.KeyValue
	for _, kv := range s.keys {
		if inRange(kv.Key, r.Key, r.RangeEnd) && (r.MaxCreateRevision == 0 || kv.CreateRevision <= r.MaxCreateRevision) {
			kvs = append(kvs, kv)
		}
	}
	sortByCreation(kvs, r.SortOrder == pb.RangeRequest_DESCEND)
	resp := &pb.RangeResponse{Header: s.header(), Count: int64(len(kvs))}
	if r.Limit > 0 && int64(len(kvs)) > r.Limit {
		kvs, resp.More = kvs[:r.Limit], true
	}
	resp.Kvs = kvs
	return resp
}

// put stores a key at revision rev.
func (s *etcdServer) put(r *pb.PutRequest, rev int64) *pb.PutResponse {
	kv := &mvccpb.KeyValue{Key: r.Key, Value: r.Value, Lease: r.Lease, CreateRevision: rev, ModRevision: rev, Version: 1}
	if old := s.keys[string(r.Key)]; old != nil {
		kv.CreateRevision, kv.Version = old.CreateRevision, old.Version+1
		if r.IgnoreLease {
			kv.Lease = old.Lease
		}
	}
	s.keys[string(r.Key)] = kv
	s.events = append(s.events, &mvccpb.Event{Type: mvccpb.Event_PUT, Kv: kv})
	return &pb.PutResponse{}
}

// deleteRange removes keys at revision rev.
func (s *etcdServer) deleteRange(r *pb.DeleteRangeRequest, rev int64) *pb.DeleteRangeResponse {
	resp := &pb.DeleteRangeResponse{}
	for k, kv := range s.keys {
		if inRange(kv.Key, r.Key, r.RangeEnd) {
			delete(s.keys, k)
			s.events = append(s.events, &mvccpb.Event{Type: mvccpb.Event_DELETE, Kv: &mvccpb.KeyValue{Key: kv.Key, ModRevision: rev}})
			resp.Deleted++
		}
	}
	return resp
}

// write runs f at the next revision and tells the watches when it changed
// something.
func (s *etcdServer) write(f func(rev int64)) {
	before := len(s.events)
	f(s.rev + 1)
	if len(s.events) > before {
		s.rev++
		close(s.changed)
		s.changed = make(chan struct{})
	}
}

func (s *etcdServer) holds(c *pb.Compare) bool {
	var kv mvccpb.KeyValue
	if stored := s.keys[string(c.Key)]; stored != nil {
		kv.CreateRevision, kv.ModRevision, kv.Lease = stored.CreateRevision, stored.ModRevision, stored.Lease
	}
	var got, want int64
	switch c.Target {
	case pb.Compare_CREATE:
		got, want = kv.CreateRevision, c.GetCreateRevision()
	case pb.Compare_MOD:
		got, want = kv.ModRevision, c.GetModRevision()
	case pb.Compare_LEASE:
		got, want = kv.Lease, c.GetLease()
	default:
		panic("comparison not supported: " + c.Target.String())
	}
	switch c.Result {
	case pb.Compare_EQUAL:
		return got == want
	case pb.Compare_LESS:
		return got < want
	default:
		panic("comparison not supported: " + c.Result.String())
	}
}

func (s *etcdServer) Range(_ context.Context, r *pb.RangeRequest) (*pb.RangeResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.get(r), nil
}

func (s *etcdServer) Put(_ context.Context, r *pb.PutRequest) (resp *pb.PutResponse, _ error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.write(func(rev int64) { resp = s.put(r, rev) })
	resp.Header = s.header()
	return resp, nil
}

func (s *etcdServer) DeleteRange(_ context.Context, r *pb.DeleteRangeRequest) (resp *pb.DeleteRangeResponse, _ error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.write(func(rev int64) { resp = s.deleteRange(r, rev) })
	resp.Header = s.header()
	return resp, nil
}

func (s *etcdServer) Txn(_ context.Context, r *pb.TxnRequest) (*pb.TxnResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	resp := &pb.TxnResponse{Succeeded: true}
	for _, c := range r.Compare {
		resp.Succeeded = resp.Succeeded && s.holds(c)
	}
	ops := r.Success
	if !resp.Succeeded {
		ops = r.Failure
	}
	s.write(func(rev int64) {
		for _, op := range ops {
			out := &pb.ResponseOp{}
			switch op := op.Request.(type) {
			case *pb.RequestOp_RequestRange:
				out.Response = &pb.ResponseOp_ResponseRange{ResponseRange: s.get(op.RequestRange)}
			case *pb.RequestOp_RequestPut:
				out.Response = &pb.ResponseOp_ResponsePut{ResponsePut: s.put(op.RequestPut, rev)}
			case *pb.RequestOp_RequestDeleteRange:
				out.Response = &pb.ResponseOp_ResponseDeleteRange{ResponseDeleteRange: s.deleteRange(op.RequestDeleteRange, rev)}
			default:
				panic("nested transactions are not supported")
			}
			resp.Responses = append(resp.Responses, out)
		}
	})
	resp.Header = s.header()
	return resp, nil
}

func (s *etcdServer) Compact(_ context.Context, r *pb.CompactionRequest) (*pb.CompactionResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.compacted = r.Revision
	return &pb.CompactionResponse{Header: s.header()}, nil
}

func (s *etcdServer) LeaseGrant(_ context.Context, r *pb.LeaseGrantRequest) (*pb.LeaseGrantResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextLeaseID++
	id := s.nextLeaseID
	ttl := time.Duration(r.TTL) * time.Second
	s.leases[id] = &serverLease{ttl: r.TTL, expiry: time.AfterFunc(ttl, func() { s.expire(id) })}
	return &pb.LeaseGrantResponse{Header: s.header(), ID: id, TTL: r.TTL}, nil
}

func (s *etcdServer) LeaseKeepAlive(stream pb.Lease_LeaseKeepAliveServer) error {
	for {
		r, err := stream.Recv()
		if err != nil {
			return err
		}
		s.mu.Lock()
		resp := &pb.LeaseKeepAliveResponse{Header: s.header(), ID: r.ID}
		if l := s.leases[r.ID]; l != nil && l.expiry.Reset(time.Duration(l.ttl)*time.Second) {
			resp.TTL = l.ttl
		}
		s.mu.Unlock()
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}

func (s *etcdServer) LeaseRevoke(_ context.Context, r *pb.LeaseRevokeRequest) (*pb.LeaseRevokeResponse, error) {
	s.expire(r.ID)
	s.mu.Lock()
	defer s.mu.Unlock()
	return &pb.LeaseRevokeResponse{Header: s.header()}, nil
}

// expire ends a lease and deletes its keys.
func (s *etcdServer) expire(id int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if l := s.leases[id]; l != nil {
		l.expiry.Stop()
		delete(s.leases, id)
	}
	s.write(func(rev int64) {
		for _, kv := range s.keys {
			if kv.Lease == id {
				s.deleteRange(&pb.DeleteRangeRequest{Key: kv.Key}, rev)
			}
		}
	})
}

func (s *etcdServer) Watch(stream pb.Watch_WatchServer) error {
	var send sync.Mutex // gRPC allows one Send at a time
	var wg sync.WaitGroup
	cancels := make(map[int64]context.CancelFunc)
	defer func() {
		for _, cancel := range cancels {
			cancel()
		}
		wg.Wait()
	}()
	for id := int64(0); ; {
		r, err := stream.Recv()
		if err != nil {
			return err
		}
		if c := r.GetCancelRequest(); c != nil {
			if cancel := cancels[c.WatchId]; cancel != nil {
				cancel()
				delete(cancels, c.WatchId)
			}
			continue
		}
		create := r.GetCreateRequest()
		if create == nil {
			continue
		}
		ctx, cancel := context.WithCancel(stream.Context())
		cancels[id] = cancel

		s.mu.Lock()
		header := s.header()
		s.mu.Unlock()
		from := create.StartRevision
		if from == 0 {
			from = header.Revision + 1 // like etcd: only what happens from now on
		}
		send.Lock()
		err = stream.Send(&pb.WatchResponse{Header: header, WatchId: id, Created: true})
		send.Unlock()
		if err != nil {
			return err
		}
		wg.Add(1)
		go func(watchID int64) {
			defer wg.Done()
			s.serveWatch(ctx, create, watchID, from, func(resp *pb.WatchResponse) error {
				send.Lock()
				defer send.Unlock()
				return stream.Send(resp)
			})
		}(id)
		id++
	}
}

// serveWatch sends the events of one watch from revision from on.
func (s *etcdServer) serveWatch(ctx context.Context, r *pb.WatchCreateRequest, id, from int64, send func(*pb.WatchResponse) error) {
	for ctx.Err() == nil {
		s.mu.Lock()
		resp := &pb.WatchResponse{Header: s.header(), WatchId: id}
		if from <= s.compacted {
			resp.Canceled, resp.CompactRevision = true, s.compacted
		} else {
			for _, ev := range s.events {
				if ev.Kv.ModRevision >= from && inRange(ev.Kv.Key, r.Key, r.RangeEnd) {
					resp.Events = append(resp.Events, ev)
				}
			}
			from = max(from, s.rev+1)
		}
		changed := s.changed
		s.mu.Unlock()
		if resp.Canceled || len(resp.Events) > 0 {
			if send(resp) != nil || resp.Canceled {
				return
			}
		}
		select {
		case <-changed:
		case <-ctx.Done():
		}
	}
}

// host is one machine with an etcd client. Its connections can be cut.
type host struct {
	*clientv3.Client
	ip string

	mu    sync.Mutex
	conns []net.Conn
	down  bool
}

func newHost(t *testing.T, vnet *wiretest.Net, ip string) *host {
	h := &host{ip: ip}
	d := vnet.Dialer(ip)
	client, err := clientv3.New(clientv3.Config{
		Endpoints: []string{serverAddr},
		Logger:    zap.NewNop(),
		DialOptions: []grpc.DialOption{grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			h.mu.Lock()
			down := h.down
			h.mu.Unlock()
			if down {
				return nil, net.ErrClosed
			}
			conn, err := d.DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, err
			}
			h.mu.Lock()
			if h.down {
				h.mu.Unlock()
				conn.Close()
				return nil, net.ErrClosed
			}
			h.conns = append(h.conns, conn)
			h.mu.Unlock()
			return conn, nil
		})},
	})
	require.NoError(t, err)
	h.Client = client
	return h
}

// disconnect closes the connections and refuses new ones until reconnect.
func (h *host) disconnect() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.down = true
	for _, conn := range h.conns {
		conn.Close()
	}
	h.conns = nil
}

func (h *host) reconnect() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.down = false
}

func sortByCreation(kvs []*mvccpb.KeyValue, descending bool) {
	slices.SortFunc(kvs, func(a, b *mvccpb.KeyValue) int {
		if descending {
			a, b = b, a
		}
		return cmp.Compare(a.CreateRevision, b.CreateRevision)
	})
}
