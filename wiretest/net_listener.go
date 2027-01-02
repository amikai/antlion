package wiretest

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"os"
	"slices"
	"syscall"
	"time"

	"github.com/amikai/antlion/internal/lock"
	"github.com/amikai/antlion/wiretest/internal/core"
)

// Listen binds a virtual TCP [StreamListener] on address.
func (n *Net) Listen(network, address string) (*StreamListener, error) {
	return n.listenOnHost(0, network, address)
}

func (n *Net) listenOnHost(explicit hostID, network, address string) (*StreamListener, error) {
	fam, err := parseVirtualNetworkFamily(network, "tcp")
	if err != nil {
		return nil, &net.OpError{Op: "listen", Net: network, Err: err}
	}
	spec, err := parseBindSpec(address, fam)
	if err != nil {
		return nil, &net.OpError{Op: "listen", Net: network, Err: err}
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		return nil, &net.OpError{Op: "listen", Net: network, Err: net.ErrClosed}
	}
	hid, ap, v6Only, err := n.resolveBindHostAndAddrLocked(explicit, fam, spec)
	if err != nil {
		return nil, &net.OpError{Op: "listen", Net: network, Err: err}
	}
	if ap.Port() == 0 {
		port, err := n.allocTCPPortLocked(hid, ap.Addr(), v6Only)
		if err != nil {
			return nil, &net.OpError{Op: "listen", Net: network, Err: err}
		}
		ap = netip.AddrPortFrom(ap.Addr(), port)
	}
	key := hostAddrPort{host: hid, ap: ap}
	if hasOverlappingBindingLocked(n.tcpListeners, hid, ap, v6Only) || n.hasOverlappingTCPClientPortLocked(hid, ap, v6Only) {
		return nil, &net.OpError{Op: "listen", Net: network, Addr: tcpAddrFromAddrPort(ap), Err: syscall.EADDRINUSE}
	}
	cfg := n.streamCfg
	ln := &StreamListener{
		net:              n,
		host:             hid,
		ap:               ap,
		v6Only:           v6Only,
		tcpAddr:          tcpAddrFromAddrPort(ap),
		cfg:              cfg,
		backlog:          cfg.effectiveBacklog(),
		acceptWake:       make(chan struct{}),
		closedCh:         make(chan struct{}),
		acceptedByClient: make(map[netip.AddrPort]uint64),
	}
	n.tcpListeners[key] = ln
	for _, pd := range n.blockedDials {
		if pd.ln == nil && !pd.handshaking && pd.srvHost == hid && n.matchesListenerAddrLocked(ln, pd.srvAP) {
			pd.ln = ln
			pd.srvDualStack = isDualStackListener(ln)
		}
	}
	return ln, nil
}

// MustListen is like [Net.Listen] but panics on error.
func (n *Net) MustListen(network, address string) *StreamListener {
	ln, err := n.Listen(network, address)
	if err != nil {
		panic(fmt.Sprintf("wiretest: MustListen(%q, %q): %v", network, address, err))
	}
	return ln
}

func (n *Net) matchesListenerAddrLocked(ln *StreamListener, dstAP netip.AddrPort) bool {
	if ln.ap.Port() != dstAP.Port() {
		return false
	}
	if ln.ap.Addr() == dstAP.Addr() {
		return true
	}
	if ln.ap.Addr().IsUnspecified() {
		if ln.ap.Addr().Is4() {
			return dstAP.Addr().Is4()
		}
		return dstAP.Addr().Is6() || !ln.v6Only
	}
	return false
}

func (n *Net) lookupTCPListenerLocked(dstHost hostID, dstAP netip.AddrPort) *StreamListener {
	if ln := n.tcpListeners[hostAddrPort{host: dstHost, ap: dstAP}]; ln != nil {
		return ln
	}
	unspec := netip.IPv4Unspecified()
	if dstAP.Addr().Is6() {
		unspec = netip.IPv6Unspecified()
	}
	if ln := n.tcpListeners[hostAddrPort{host: dstHost, ap: netip.AddrPortFrom(unspec, dstAP.Port())}]; ln != nil {
		return ln
	}
	if dstAP.Addr().Is4() {
		if ln := n.tcpListeners[hostAddrPort{host: dstHost, ap: netip.AddrPortFrom(netip.IPv6Unspecified(), dstAP.Port())}]; ln != nil && !ln.v6Only {
			return ln
		}
	}
	return nil
}

func (n *Net) streamLinkMetas(st *activeStream) (c2sMeta, s2cMeta StreamLinkMeta) {
	c2sMeta = StreamLinkMeta{
		From:             st.cliAP,
		To:               st.srvAP,
		DialedFrom:       st.dialedAP,
		Seed:             splitMix64(hashAddrPort(n.seed^0x4332535f4c494e4b, st.dialedAP)^hashAddrPort(0x9e3779b97f4a7c15, st.srvAP)) ^ splitMix64(st.clientSeq*0xbf58476d1ce4e5b9),
		IsClientToServer: true,
	}
	s2cMeta = StreamLinkMeta{
		From:             st.srvAP,
		To:               st.cliAP,
		DialedFrom:       st.dialedAP,
		Seed:             splitMix64(hashAddrPort(n.seed^0x5332435f4c494e4b, st.dialedAP)^hashAddrPort(0x517cc1b727220a95, st.srvAP)) ^ splitMix64(st.clientSeq*0x94d049bb133111eb),
		IsClientToServer: false,
	}
	return c2sMeta, s2cMeta
}

func (n *Net) attachStreamHooksLocked(st *activeStream) {
	st.cliConn.setWriteActivityHook(func(seq uint64, at time.Time) {
		n.onStreamWriteActivity(st, true, seq, at)
	})
	st.srvConn.setWriteActivityHook(func(seq uint64, at time.Time) {
		n.onStreamWriteActivity(st, false, seq, at)
	})
	st.cliConn.setKeepAliveHook(func(on bool, cfg net.KeepAliveConfig) {
		n.mu.Lock()
		n.scheduleKeepAliveLocked(st, true, on, cfg)
		n.mu.Unlock()
	})
	st.srvConn.setKeepAliveHook(func(on bool, cfg net.KeepAliveConfig) {
		n.mu.Lock()
		n.scheduleKeepAliveLocked(st, false, on, cfg)
		n.mu.Unlock()
	})
	discHook := func(fromCli bool) func(useReset bool) {
		return func(useReset bool) {
			n.mu.Lock()
			countDisc := !st.disconnected
			if countDisc {
				st.disconnected = true
				n.streamStats.Disconnects++
			}
			countReset := useReset && !st.resetRecorded
			if countReset {
				st.resetRecorded = true
				n.streamStats.Resets++
			}
			from, to := st.srvAP, st.cliAP
			if fromCli {
				from, to = st.cliAP, st.srvAP
			}
			if useReset {
				n.recordTraceLocked(TraceEvent{
					ConnSeq: st.seq,
					At:      time.Now(),
					Kind:    TraceConnReset,
					From:    from,
					To:      to,
					Reason:  "disconnect",
				}, nil)
			} else {
				n.recordTraceLocked(TraceEvent{
					ConnSeq: st.seq,
					At:      time.Now(),
					Kind:    TraceConnDisconnected,
					From:    from,
					To:      to,
					Reason:  "disconnect",
				}, nil)
			}
			if st.ln != nil && (countDisc || countReset) {
				st.ln.mu.Lock()
				if countDisc {
					st.ln.stats.Disconnects++
				}
				if countReset {
					st.ln.stats.Resets++
				}
				st.ln.mu.Unlock()
			}
			n.mu.Unlock()
			n.dispatchTrace()
		}
	}
	st.cliConn.setDisconnectHook(discHook(true))
	st.srvConn.setDisconnectHook(discHook(false))
	st.cliConn.setResetHook(func() {
		n.mu.Lock()
		n.recordTraceLocked(TraceEvent{
			ConnSeq: st.seq,
			At:      time.Now(),
			Kind:    TraceConnReset,
			From:    st.cliAP,
			To:      st.srvAP,
			Reason:  "reset",
		}, nil)
		n.mu.Unlock()
		n.dispatchTrace()
	})
	st.srvConn.setResetHook(func() {
		n.mu.Lock()
		n.recordTraceLocked(TraceEvent{
			ConnSeq: st.seq,
			At:      time.Now(),
			Kind:    TraceConnReset,
			From:    st.srvAP,
			To:      st.cliAP,
			Reason:  "reset",
		}, nil)
		n.mu.Unlock()
		n.dispatchTrace()
	})
}

func (n *Net) removeStream(srvConn *StreamConn, cliHost hostID, cliAP netip.AddrPort, seq uint64) {
	n.mu.Lock()
	st := n.streams[srvConn]
	if st != nil {
		n.recordTraceLocked(TraceEvent{
			ConnSeq: st.seq,
			At:      time.Now(),
			Kind:    TraceConnClosed,
			From:    st.cliAP,
			To:      st.srvAP,
			Reason:  "closed",
		}, nil)
	}
	delete(n.streams, srvConn)
	n.releaseClientPortLocked(hostAddrPort{host: cliHost, ap: cliAP}, seq)
	n.mu.Unlock()
	n.dispatchTrace()
}

// StreamListener is a TCP listener owned by a [Net].
type StreamListener struct {
	net     *Net
	host    hostID
	ap      netip.AddrPort
	v6Only  bool
	tcpAddr *net.TCPAddr

	pending        tcpDialQueue
	handshaking    int
	backlog        int
	acceptWake     chan struct{}
	acceptDeadline time.Time
	closed         bool
	closedCh       chan struct{}

	// Guarded by l.mu (acquired only after net.mu when both are held).
	mu               lock.Mutex
	cfg              StreamConfig
	hooks            []connHookEntry
	acceptedByClient map[netip.AddrPort]uint64
	stats            StreamStats
}

func (l *StreamListener) sortKey() (hostID, netip.AddrPort) { return l.host, l.ap }

func (l *StreamListener) isV6Only() bool { return l.v6Only }

func (l *StreamListener) setConfigLocked(cfg StreamConfig) {
	l.backlog = cfg.effectiveBacklog()
	l.mu.Lock()
	l.cfg = cfg
	l.mu.Unlock()
}

// SetConfig updates the listener's [StreamConfig] (including Backlog). Panics
// if cfg is invalid.
func (l *StreamListener) SetConfig(cfg StreamConfig) {
	validateStreamConfig(cfg)
	l.net.mu.Lock()
	l.setConfigLocked(cfg)
	l.net.mu.Unlock()
}

// Config returns the listener's current [StreamConfig].
func (l *StreamListener) Config() StreamConfig {
	l.mu.Lock()
	cfg := l.cfg
	l.mu.Unlock()
	return cfg
}

// AddConnHook appends a listener-scoped [ConnHook] and returns an idempotent
// remove function.
func (l *StreamListener) AddConnHook(h ConnHook) func() {
	l.net.mu.Lock()
	l.net.nextHookID++
	id := l.net.nextHookID
	l.net.mu.Unlock()
	l.mu.Lock()
	l.hooks = append(l.hooks, connHookEntry{id: id, hook: h})
	l.mu.Unlock()
	return func() {
		l.mu.Lock()
		l.hooks = slices.DeleteFunc(l.hooks, func(e connHookEntry) bool { return e.id == id })
		l.mu.Unlock()
	}
}

// Stats returns listener-attributed TCP counters.
func (l *StreamListener) Stats() StreamStats {
	l.mu.Lock()
	st := l.stats
	l.mu.Unlock()
	return st
}

// Dial connects to this listener on its owning [Net] using [context.Background].
func (l *StreamListener) Dial(network, address string) (net.Conn, error) {
	return l.DialContext(context.Background(), network, address)
}

// DialStream connects to this listener on its owning [Net] using
// [context.Background] and returns the concrete [*StreamConn].
func (l *StreamListener) DialStream() (*StreamConn, error) {
	return l.DialStreamContext(context.Background())
}

// DialStreamContext connects to this listener on its owning [Net] using ctx
// and returns the concrete [*StreamConn]. Panics if ctx is nil.
func (l *StreamListener) DialStreamContext(ctx context.Context) (*StreamConn, error) {
	c, err := l.DialContext(ctx, "tcp", "")
	if err != nil {
		return nil, err
	}
	return c.(*StreamConn), nil
}

// DialContext dials this listener on its owning [Net]. Panics if ctx is nil.
func (l *StreamListener) DialContext(ctx context.Context, network, _ string) (net.Conn, error) {
	if ctx == nil {
		panic("wiretest: nil Context")
	}
	if network == "" || network == "pipe" {
		network = "tcp"
	}
	if _, err := parseVirtualNetworkFamily(network, "tcp"); err != nil {
		return nil, &net.OpError{Op: "dial", Net: network, Err: err}
	}
	l.net.mu.Lock()
	closed := l.closed || l.net.closed
	l.net.mu.Unlock()
	if closed {
		return nil, &net.OpError{Op: "dial", Net: network, Addr: l.Addr(), Err: net.ErrClosed}
	}
	dst := l.ap
	if dst.Addr().IsUnspecified() {
		fam, _ := parseVirtualNetworkFamily(network, "tcp")
		useV6 := dst.Addr().Is6()
		if useV6 && !l.v6Only {
			if fam == "4" {
				useV6 = false
			} else if fam == "" {
				l.net.mu.Lock()
				hs := l.net.hosts[l.host]
				hasV4 := hs == nil || hs.hasFamily(false)
				l.net.mu.Unlock()
				if hasV4 {
					useV6 = false
				}
			}
		}
		if useV6 {
			dst = netip.AddrPortFrom(ipv6Loopback, dst.Port())
		} else {
			dst = netip.AddrPortFrom(ipv4Loopback, dst.Port())
		}
	}
	return l.net.dialFromHostContext(ctx, l.host, network, "", dst.String())
}

// AcceptStream waits for and returns the next established [*StreamConn] from
// the listener's backlog in FIFO order, running any registered OnAccept hooks
// before returning.
func (l *StreamListener) AcceptStream() (*StreamConn, error) {
	c, err := l.Accept()
	if err != nil {
		return nil, err
	}
	return c.(*StreamConn), nil
}

// Accept waits for and returns the next established connection from the
// listener's backlog in FIFO order, running any registered OnAccept hooks
// before returning.
func (l *StreamListener) Accept() (net.Conn, error) {
	for {
		l.net.mu.Lock()
		if l.closed || l.net.closed {
			l.net.mu.Unlock()
			return nil, &net.OpError{Op: "accept", Net: "tcp", Addr: l.Addr(), Err: net.ErrClosed}
		}
		dl := l.acceptDeadline
		if !dl.IsZero() && !time.Now().Before(dl) {
			l.net.mu.Unlock()
			return nil, &net.OpError{Op: "accept", Net: "tcp", Addr: l.Addr(), Err: os.ErrDeadlineExceeded}
		}
		var claimed *pendingTCPDial
		if len(l.pending) > 0 {
			claimed = l.pending[0]
			l.pending = slices.Delete(l.pending, 0, 1)
		}
		if claimed != nil {
			st := l.net.streams[claimed.srvConn]
			info := ConnInfo{
				Seq:        claimed.seq,
				ClientSeq:  claimed.clientSeq,
				ClientAddr: tcpAddrFromAddrPort(claimed.cliAP),
				ServerAddr: tcpAddrFromAddrPort(claimed.srvAP),
				Conn:       claimed.srvConn,
			}
			hooks := l.net.snapshotConnHooksLocked(l)
			l.net.mu.Unlock()

			func() {
				panicked := true
				defer func() {
					if panicked {
						_ = claimed.srvConn.Close()
					}
				}()
				runAcceptHooks(hooks, info)
				panicked = false
			}()

			l.net.mu.Lock()
			if st != nil {
				st.accepted = true
			}
			l.net.streamStats.Accepted++
			l.mu.Lock()
			l.stats.Accepted++
			l.mu.Unlock()
			l.net.recordTraceLocked(TraceEvent{
				ConnSeq: claimed.seq,
				At:      time.Now(),
				Kind:    TraceConnAccepted,
				From:    claimed.cliAP,
				To:      claimed.srvAP,
				Reason:  "accept",
			}, nil)
			l.net.mu.Unlock()
			l.net.dispatchTrace()
			return claimed.srvConn, nil
		}
		wake := l.acceptWake
		closedCh := l.closedCh
		netClosedCh := l.net.closedCh
		l.net.mu.Unlock()
		core.WaitDeadline(dl, closedCh, netClosedCh, wake, nil)
	}
}

// Close closes the listener. Unblocked pending dials receive
// [syscall.ECONNREFUSED], while already-established connections waiting in the
// backlog receive [syscall.ECONNRESET]. Peer-side [syscall.ECONNRESET]
// delivery is wire-gated while [Host.Isolate], a directed partition, or
// [Net.Hold] blocks server-to-client traffic; the remote client observes
// [syscall.ECONNRESET] once unblocked.
func (l *StreamListener) Close() error {
	var backlog []*StreamConn
	l.net.mu.Lock()
	if !l.closed {
		l.closed = true
		close(l.closedCh)
		delete(l.net.tcpListeners, hostAddrPort{host: l.host, ap: l.ap})
		for _, pd := range l.net.blockedDials {
			if pd.ln != l || pd.ended() {
				continue
			}
			if !pd.blocked && pd.closeErr == nil {
				pd.closeErr = syscall.ECONNREFUSED
				core.NotifyChan(&pd.blockWake)
			}
			pd.ln = nil
		}
		for _, pd := range l.pending {
			if pd.srvConn != nil {
				backlog = append(backlog, pd.srvConn)
			}
		}
		l.pending = nil
	}
	l.net.mu.Unlock()

	for _, sc := range backlog {
		_ = sc.abortPeer(syscall.ECONNRESET, false)
		sc.gate.MarkClosed()
	}
	return nil
}

// SetDeadline sets the listener accept deadline.
func (l *StreamListener) SetDeadline(t time.Time) error {
	l.net.mu.Lock()
	if l.closed || l.net.closed {
		l.net.mu.Unlock()
		return net.ErrClosed
	}
	l.acceptDeadline = t
	core.NotifyChan(&l.acceptWake)
	l.net.mu.Unlock()
	return nil
}

// Addr returns the listener's bound TCP address.
func (l *StreamListener) Addr() net.Addr {
	return &net.TCPAddr{IP: append(net.IP(nil), l.tcpAddr.IP...), Port: l.tcpAddr.Port}
}
