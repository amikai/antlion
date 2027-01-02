package frp_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/fatedier/frp/client"
	"github.com/fatedier/frp/pkg/auth"
	"github.com/fatedier/frp/pkg/config/source"
	v1 "github.com/fatedier/frp/pkg/config/v1"
	"github.com/fatedier/frp/pkg/msg"
	plugin "github.com/fatedier/frp/pkg/plugin/server"
	"github.com/fatedier/frp/pkg/util/log"
	netpkg "github.com/fatedier/frp/pkg/util/net"
	"github.com/fatedier/frp/pkg/util/util"
	"github.com/fatedier/frp/pkg/util/vhost"
	"github.com/fatedier/frp/server"
	"github.com/fatedier/frp/server/controller"
	"github.com/fatedier/frp/server/proxy"
	"github.com/fatedier/frp/server/registry"
	"github.com/fatedier/frp/server/visitor"
	"github.com/fatedier/golib/crypto"
	libio "github.com/fatedier/golib/io"
	fmux "github.com/fatedier/yamux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func skipUpstreamBug(t *testing.T, issue int, symptom string) {
	t.Helper()
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skipf("upstream bug in fatedier/frp ffbcb41 (also v0.73.0), https://github.com/fatedier/frp/issues/%d: %s", issue, symptom)
	}
}

const (
	frpsAddr = "10.0.0.1:7000"
	webAddr  = "10.0.0.1:80" // vhostHTTPPort of frps
	frpcHost = "10.0.0.2"    // the local services run here too
	userHost = "10.0.0.3"
	domain   = "app.test"
	secret   = "stcp secret"
)

// frps is the server side of frp without its sockets: server.Service listens on
// real ports, which the virtual clock does not allow. The control connections,
// proxies, plugins, HTTP reverse proxy and yamux are frp's own code.
type frps struct {
	cfg      *v1.ServerConfig
	rc       *controller.ResourceController
	controls *server.ControlManager
	proxies  *proxy.Manager
}

func startFrps(t *testing.T, vnet *wiretest.Net, plugins ...plugin.Plugin) *frps {
	t.Helper()
	log.InitLogger("console", "error", 0, true)
	cfg := &v1.ServerConfig{VhostHTTPPort: 80}
	require.NoError(t, cfg.Complete())
	pm := plugin.NewManager()
	for _, p := range plugins {
		pm.Register(p)
	}
	s := &frps{
		cfg: cfg,
		rc: &controller.ResourceController{
			VisitorManager:   visitor.NewManager(),
			HTTPReverseProxy: vhost.NewHTTPReverseProxy(vhost.HTTPReverseProxyOptions{}, vhost.NewRouters()),
			PluginManager:    pm,
			StatsClock:       netpkg.NewCoarseClock(time.Second),
		},
		controls: server.NewControlManager(registry.NewClientRegistry()),
		proxies:  proxy.NewManager(),
	}

	l := vnet.MustListen("tcp", frpsAddr)
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go s.serveSession(conn)
		}
	}()
	web := &http.Server{Handler: s.rc.HTTPReverseProxy}
	go web.Serve(vnet.MustListen("tcp", webAddr))
	t.Cleanup(func() {
		l.Close()
		web.Close()
		s.controls.Close()
		s.rc.HTTPReverseProxy.Close()
		s.rc.Close()
	})
	return s
}

func (s *frps) serveSession(conn net.Conn) {
	session, err := fmux.Server(conn, netpkg.NewYamuxConfig(30*time.Second, io.Discard))
	if err != nil {
		conn.Close()
		return
	}
	defer session.Close()
	for {
		stream, err := session.AcceptStream()
		if err != nil {
			return
		}
		go func() {
			if err := s.serveStream(session, stream); err != nil {
				stream.Close()
			}
		}()
	}
}

// serveStream does what server.Service.handleConnection does for a login and
// for a work connection.
func (s *frps) serveStream(session io.Closer, conn net.Conn) error {
	plain := msg.NewConn(conn, msg.NewV1ReadWriter(conn))
	first, err := plain.ReadMsg()
	if err != nil {
		return err
	}
	switch m := first.(type) {
	case *msg.Login:
		m.RunID = "run"
		ctx := context.Background()
		verifier, err := auth.AlwaysPassVerifier.VerifyLogin(ctx, m)
		if err != nil {
			return err
		}
		block, err := crypto.NewBlock(nil)
		if err != nil {
			return err
		}
		encrypted, err := netpkg.NewCryptoReadWriterWithBlock(conn, block)
		if err != nil {
			return err
		}
		ctl, err := server.NewControl(ctx, &server.SessionContext{
			RC:              s.rc,
			PxyManager:      s.proxies,
			PluginManager:   s.rc.PluginManager,
			AuthVerifier:    verifier,
			EncryptionBlock: block,
			Conn:            msg.NewConn(conn, msg.NewV1ReadWriter(encrypted)),
			Session:         session,
			LoginMsg:        m,
			ServerCfg:       s.cfg,
			WireProtocol:    "v1",
		})
		if err != nil {
			return err
		}
		if err := s.controls.Add(ctl); err != nil {
			return err
		}
		if _, err := s.controls.Activate(ctl); err != nil {
			return err
		}
		if err := plain.WriteMsg(&msg.LoginResp{RunID: m.RunID}); err != nil {
			return err
		}
		ctl.Start()
		return nil
	case *msg.NewWorkConn:
		ctl, ok := s.controls.GetByID(m.RunID)
		if !ok {
			return errors.New("unknown client")
		}
		return s.controls.RegisterWorkConn(ctl, proxy.NewWorkConn(plain))
	default:
		return fmt.Errorf("unexpected first message %T", first)
	}
}

// connector gives frpc its connection to frps, with yamux as in the default
// configuration (transport.tcpMux = true).
type connector struct {
	vnet    *wiretest.Net
	session *fmux.Session
}

func (c *connector) Open() error {
	conn, err := c.vnet.DialFromContext(context.Background(), "tcp", frpcHost+":0", frpsAddr)
	if err != nil {
		return err
	}
	c.session, err = fmux.Client(conn, netpkg.NewYamuxConfig(30*time.Second, io.Discard))
	return err
}

func (c *connector) Connect() (net.Conn, error) { return c.session.OpenStream() }

func (c *connector) Close() error {
	if c.session == nil {
		return nil
	}
	return c.session.Close()
}

// simulate runs one test on the virtual clock. yamux keeps timers in a
// sync.Pool, and a timer from one bubble must not be used in the next. Two
// garbage collections empty the pool.
func simulate(t *testing.T, f func(t *testing.T)) {
	t.Helper()
	runtime.GC()
	runtime.GC()
	synctest.Test(t, f)
}

// startFrpc runs frp's own client service. Only the two dials are replaced: to
// frps, and to the local service.
func startFrpc(t *testing.T, vnet *wiretest.Net, p v1.ProxyConfigurer) {
	t.Helper()
	src := source.NewConfigSource()
	require.NoError(t, src.ReplaceAll([]v1.ProxyConfigurer{p}, nil))
	svc, err := client.NewService(client.ServiceOptions{
		Common:                 &v1.ClientCommonConfig{},
		ConfigSourceAggregator: source.NewAggregator(src),
		ConnectorCreator: func(context.Context, *v1.ClientCommonConfig) client.Connector {
			return &connector{vnet: vnet}
		},
		HandleWorkConnCb: func(cfg *v1.ProxyBaseConfig, work net.Conn, _ *msg.StartWorkConn) bool {
			defer work.Close()
			local, err := vnet.DialFromContext(context.Background(), "tcp", frpcHost+":0", fmt.Sprintf("%s:%d", frpcHost, cfg.LocalPort))
			if err == nil {
				libio.Join(local, work)
			}
			return false
		},
	})
	require.NoError(t, err)
	go svc.Run(context.Background())
	t.Cleanup(svc.Close)
}

func httpProxy(localPort int) v1.ProxyConfigurer {
	p := &v1.HTTPProxyConfig{}
	p.Name, p.Type, p.LocalPort = "web", "http", localPort
	p.CustomDomains = []string{domain}
	p.Complete()
	return p
}

// startWeb runs a local web service that answers every request with body.
func startWeb(t *testing.T, vnet *wiretest.Net, port int, body string) {
	t.Helper()
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, body)
	})}
	go srv.Serve(vnet.MustListen("tcp", fmt.Sprintf("%s:%d", frpcHost, port)))
	t.Cleanup(func() { srv.Close() })
}

// get sends one request as a user of the web service, on a new connection.
func get(t *testing.T, vnet *wiretest.Net) string {
	t.Helper()
	tr := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return vnet.DialFromContext(ctx, "tcp", userHost+":0", webAddr)
		},
	}
	defer tr.CloseIdleConnections()
	resp, err := (&http.Client{Transport: tr, Timeout: 10 * time.Second}).Get("http://" + domain + "/")
	if err != nil {
		return err.Error()
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err.Error()
	}
	if resp.StatusCode != http.StatusOK {
		return resp.Status
	}
	return string(body)
}

// slowPlugin is a server plugin whose first NewProxy call takes firstDelay.
type slowPlugin struct {
	firstDelay time.Duration
	calls      atomic.Int32
}

func (*slowPlugin) Name() string             { return "slow" }
func (*slowPlugin) IsSupport(op string) bool { return op == plugin.OpNewProxy }

func (p *slowPlugin) Handle(ctx context.Context, _ string, content any) (*plugin.Response, any, error) {
	if p.calls.Add(1) == 1 {
		// The HTTP plugin client gives up after 30 s, the default timeout.
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-time.After(p.firstDelay):
		}
	}
	return &plugin.Response{Unchange: true}, content, nil
}

// frpc sends NewProxy again when frps does not answer within 20 s, and it tries
// again 30 s after an error. One call of a server plugin may take 30 s, so frps
// can answer the first message with an error and accept the second one right
// away. frpc ignores that success, because it already waits after the error. Every
// later try fails with "already exists": frps holds the proxy, and frpc closes
// every connection that frps gives it.
//
// The documentation does not say that a proxy recovers after such an error, but
// frpc retries for exactly that reason. The harm: one slow answer of the plugin
// takes the proxy down until somebody restarts frpc.
func TestProxyRecoversAfterOneSlowPluginCall(t *testing.T) {
	for _, tc := range []struct {
		name  string
		delay time.Duration
		bug   bool
	}{
		{"control: answer after 15 s", 15 * time.Second, false},
		{"no answer to the first call", time.Hour, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.bug {
				skipUpstreamBug(t, 5810, "one server plugin call that times out leaves the proxy dead until frpc restarts")
			}
			simulate(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				t.Cleanup(func() { vnet.Close() })
				slow := &slowPlugin{firstDelay: tc.delay}
				startFrps(t, vnet, slow)
				startWeb(t, vnet, 8080, "hello")
				startFrpc(t, vnet, httpProxy(8080))

				time.Sleep(5 * time.Minute)
				assert.Equal(t, "hello", get(t, vnet), "5 minutes after the start, %d plugin calls", slow.calls.Load())
			})
		})
	}
}

// A user downloads a file through a proxy and stops reading for a while, as a
// paused video player does. The local service has sent everything and has
// closed its connection. After 5 minutes (StreamCloseTimeout) yamux resets the
// stream, and frps throws away what it had already received.
//
// yamux documents the reset, frp does not mention a limit. The harm: the user
// gets a normal end of file, so a protocol that ends its data by closing the
// connection takes the short file as complete. With tcpMux = false nothing is
// lost.
func TestPausedDownloadIsComplete(t *testing.T) {
	for _, tc := range []struct {
		name  string
		pause time.Duration
		bug   bool
	}{
		{"control: pause of 4 minutes", 4 * time.Minute, false},
		{"pause of 6 minutes", 6 * time.Minute, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.bug {
				skipUpstreamBug(t, 5811, "a download that pauses for over 5 minutes ends early with a clean end of file")
			}
			simulate(t, func(t *testing.T) {
				vnet := wiretest.NewNet(1)
				t.Cleanup(func() { vnet.Close() })
				frps := startFrps(t, vnet)
				// It fits into yamux's first window, so frpc hands over all of
				// it and closes the stream before the user reads on.
				file := bytes.Repeat([]byte("0123456789abcdef"), 384<<10/16)
				files := vnet.MustListen("tcp", frpcHost+":9000")
				t.Cleanup(func() { files.Close() })
				go func() {
					conn, err := files.Accept()
					if err != nil {
						return
					}
					conn.Write(file)
					conn.Close()
				}()

				p := &v1.STCPProxyConfig{Secretkey: secret, AllowUsers: []string{"*"}}
				p.Name, p.Type, p.LocalPort = "files", "stcp", 9000
				p.Complete()
				startFrpc(t, vnet, p)
				time.Sleep(5 * time.Second)

				// The user's connection arrives at frps.
				l := vnet.MustListen("tcp", "10.0.0.1:9001")
				t.Cleanup(func() { l.Close() })
				accepted := make(chan net.Conn, 1)
				go func() {
					conn, _ := l.Accept()
					accepted <- conn
				}()
				user, err := vnet.DialFromContext(t.Context(), "tcp", userHost+":0", "10.0.0.1:9001")
				require.NoError(t, err)
				t.Cleanup(func() { user.Close() })
				require.NoError(t, user.(*wiretest.StreamConn).SetReadBufferSize(wiretest.BufferBytes(64<<10)))
				now := time.Now().Unix()
				require.NoError(t, frps.rc.VisitorManager.NewConn("files", <-accepted, now, util.GetAuthKey(secret, now), false, false, "", "v1"))

				time.Sleep(tc.pause)
				user.SetReadDeadline(time.Now().Add(time.Minute))
				got, err := io.ReadAll(user)
				require.NoError(t, err, "a broken transfer that the user can see is fine")
				assert.Equal(t, len(file), len(got), "bytes received before a clean end of file")
			})
		})
	}
}
