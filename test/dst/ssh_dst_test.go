package dst_test

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/crypto/ssh"
	"pgregory.net/rapid"

	"github.com/amikai/testkit/sshtest"
	"github.com/amikai/testkit/wiretest"
)

type sshSimResult struct {
	trace    []string
	commands []sshtest.Command
	netStats wiretest.StreamStats
	lnStats  wiretest.StreamStats
}

type sshDSTClient struct {
	id        int
	ip        string
	hostAddr  net.Addr
	user      string
	pass      string
	rng       *rand.Rand
	handshake *pcgReader

	rawConn net.Conn
	sshCli  *ssh.Client
	shellCh ssh.Channel
	stdout  *bufio.Reader
	mode    string
}

func (c *sshDSTClient) closeShell() {
	if c.shellCh != nil {
		_ = c.shellCh.Close()
		c.shellCh = nil
	}
	c.stdout = nil
	c.mode = ""
}

func (c *sshDSTClient) reset() {
	c.closeShell()
	if c.sshCli != nil {
		_ = c.sshCli.Close()
		c.sshCli = nil
	}
	if c.rawConn != nil {
		_ = c.rawConn.Close()
		c.rawConn = nil
	}
}

func (c *sshDSTClient) readUntilSuffix(suffix string) (string, error) {
	var buf []byte
	for {
		b, err := c.stdout.ReadByte()
		if err != nil {
			return string(buf), err
		}
		buf = append(buf, b)
		if strings.HasSuffix(string(buf), suffix) {
			return string(buf), nil
		}
		if len(buf) > 16<<10 {
			return string(buf), errors.New("prompt suffix not found within 16 KiB")
		}
	}
}

func (c *sshDSTClient) writeSegmented(s string) error {
	for len(s) > 0 {
		n := min(1+c.rng.IntN(4), len(s))
		if _, err := io.WriteString(c.shellCh, s[:n]); err != nil {
			return err
		}
		synctest.Wait()
		s = s[n:]
	}
	return nil
}

func dstSSHModes() []sshtest.Mode {
	return []sshtest.Mode{
		{
			Name:   "exec",
			Prompt: "sw1>",
			Next:   map[string]string{"enable": "priv"},
		},
		{
			Name:     "priv",
			Prompt:   "sw1#",
			Password: "en-s3cret",
			Next: map[string]string{
				"configure terminal": "config",
				"disable":            "exec",
			},
		},
		{
			Name:     "config",
			Prompt:   "sw1(config)#",
			Password: "cfg-s3cret",
			Next: map[string]string{
				"end":  "priv",
				"exit": "priv",
			},
		},
	}
}

func promptForSSHMode(mode string) string {
	switch mode {
	case "priv":
		return "sw1#"
	case "config":
		return "sw1(config)#"
	default:
		return "sw1>"
	}
}

func runSSHDST(t *testing.T, seed uint64, steps int, chaos bool) sshSimResult {
	t.Helper()
	var res sshSimResult

	synctest.Test(t, func(t *testing.T) {
		epoch := time.Now()
		_ = epoch
		ctrl := rand.New(rand.NewPCG(seed, 0x5522))

		vnet := wiretest.NewNet(seed)
		defer vnet.Close()
		cfg := wiretest.StreamConfig{
			MinDelay:   time.Millisecond,
			MaxDelay:   3 * time.Millisecond,
			MinSegment: 48,
			MaxSegment: 256,
		}
		if chaos {
			cfg.MaxJitter = time.Millisecond
			cfg.DisconnectRate = 0.35
			cfg.MinDisconnectByte = 1800
			cfg.MaxDisconnectByte = 4200
			cfg.ResetRate = 0.50
		}
		vnet.SetStreamConfig(cfg)

		const srvBind = "10.0.0.1:2222"
		ln := vnet.MustListen("tcp", srvBind)
		srvAddr := ln.Addr()

		srv := sshtest.NewUnstartedServer(nil)
		srv.Listener = ln
		srv.Banner = "Authorized access only\n"
		srv.SetModes(dstSSHModes())
		srv.SetUser("alice", "pw-alice")
		srv.SetUser("bob", "pw-bob")
		srv.SetUser("ops", "pw-ops")
		srv.SetOutput("show version", "TestOS 1.0\nUptime 5d")
		srv.SetOutput("hostname edge-01", "")

		srv.SetOnCommand(func(e *sshtest.Exchange) {
			switch e.Line {
			case "show running-config":
				e.Delay = 3 * time.Millisecond
				e.Output = fmt.Sprintf("building config...\nhostname edge-01\n! user=%s mode=%s", e.User, e.Mode)
			case "show tech":
				e.SendChunks(
					sshtest.Chunk{Data: "section-1\r\n"},
					sshtest.Chunk{Delay: 2 * time.Millisecond, Data: "section-2\r\n" + promptForSSHMode(e.Mode)},
				)
			case "jump config":
				e.Output = "entering config"
				e.NextMode = "config"
			case "exec status":
				e.Delay = 2 * time.Millisecond
				e.Output = fmt.Sprintf("status=ok user=%s seq=%d\n", e.User, e.Seq)
				e.ExitStatus = 0
			case "exec fail":
				e.Output = "diagnostic error\n"
				e.ExitStatus = 7
			case "abort-conn":
				e.Output = "closing transport"
				e.CloseConn = true
			}
		})
		srv.Start()
		defer srv.Close()

		users := [3][2]string{
			{"alice", "pw-alice"},
			{"bob", "pw-bob"},
			{"ops", "pw-ops"},
		}
		clients := make([]*sshDSTClient, 3)
		for i := range clients {
			clients[i] = &sshDSTClient{
				id:        i,
				ip:        fmt.Sprintf("10.0.1.%d", i+1),
				hostAddr:  &net.IPAddr{IP: net.IPv4(10, 0, 1, byte(i+1))},
				user:      users[i][0],
				pass:      users[i][1],
				rng:       rand.New(rand.NewPCG(seed, uint64(0x2210+i))),
				handshake: &pcgReader{rng: rand.New(rand.NewPCG(seed, uint64(0x2290+i)))},
			}
		}

		ensureSSHClient := func(c *sshDSTClient) bool {
			if c.sshCli != nil {
				return true
			}
			dialCtx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
			raw, err := vnet.DialFromContext(dialCtx, "tcp", c.ip+":0", srv.Addr)
			cancel()
			if err != nil {
				return false
			}
			_ = raw.SetDeadline(time.Now().Add(500 * time.Millisecond))
			cfg := srv.ClientConfig(c.user, c.pass)
			cfg.Rand = c.handshake
			sc, chans, reqs, err := ssh.NewClientConn(raw, srv.Addr, cfg)
			if err != nil {
				_ = raw.Close()
				return false
			}
			_ = raw.SetDeadline(time.Time{})
			c.rawConn = raw
			c.sshCli = ssh.NewClient(sc, chans, reqs)
			return true
		}

		ensureShell := func(c *sshDSTClient) bool {
			if !ensureSSHClient(c) {
				return false
			}
			if c.shellCh != nil {
				return true
			}
			_ = c.rawConn.SetDeadline(time.Now().Add(400 * time.Millisecond))
			ch, chReqs, err := c.sshCli.OpenChannel("session", nil)
			if err != nil {
				c.reset()
				return false
			}
			go ssh.DiscardRequests(chReqs)
			ptyReq := struct {
				Term          string
				Columns, Rows uint32
				Width, Height uint32
				Modes         string
			}{Term: "xterm", Columns: 80, Rows: 24}
			if ok, err := ch.SendRequest("pty-req", true, ssh.Marshal(&ptyReq)); err != nil || !ok {
				_ = ch.Close()
				c.reset()
				return false
			}
			if ok, err := ch.SendRequest("shell", true, nil); err != nil || !ok {
				_ = ch.Close()
				c.reset()
				return false
			}
			c.shellCh = ch
			c.stdout = bufio.NewReader(ch)
			c.mode = "exec"
			out, err := c.readUntilSuffix("sw1>")
			_ = c.rawConn.SetDeadline(time.Time{})
			if err != nil || !strings.Contains(out, "Authorized access only\r\n") {
				c.reset()
				return false
			}
			return true
		}

		runShellCommand := func(c *sshDSTClient, line, wantSub, nextMode, password string) bool {
			if !ensureShell(c) {
				return false
			}
			_ = c.rawConn.SetDeadline(time.Now().Add(400 * time.Millisecond))
			eol := "\r\n"
			if c.rng.IntN(2) == 0 {
				eol = "\n"
			}
			if err := c.writeSegmented(line + eol); err != nil {
				c.reset()
				return false
			}
			if password != "" {
				if _, err := c.readUntilSuffix("Password: "); err != nil {
					c.reset()
					return false
				}
				if err := c.writeSegmented(password + eol); err != nil {
					c.reset()
					return false
				}
			}
			wantPrompt := promptForSSHMode(nextMode)
			out, err := c.readUntilSuffix(wantPrompt)
			_ = c.rawConn.SetDeadline(time.Time{})
			if err != nil {
				c.reset()
				return false
			}
			if wantSub != "" && !strings.Contains(out, wantSub) {
				t.Fatalf("client %d shell output %q missing %q for command %q", c.id, out, wantSub, line)
			}
			c.mode = nextMode
			return true
		}

		runExecRequest := func(c *sshDSTClient, cmdLine string, wantExit int, wantSub string) bool {
			if !ensureSSHClient(c) {
				return false
			}
			_ = c.rawConn.SetDeadline(time.Now().Add(400 * time.Millisecond))
			ch, chReqs, err := c.sshCli.OpenChannel("session", nil)
			if err != nil {
				c.reset()
				return false
			}
			exitCh := make(chan int, 1)
			var reqWG sync.WaitGroup
			reqWG.Add(1)
			go func() {
				defer reqWG.Done()
				gotExit := false
				for req := range chReqs {
					if req.Type == "exit-status" && len(req.Payload) == 4 && !gotExit {
						code := int(uint32(req.Payload[0])<<24 | uint32(req.Payload[1])<<16 | uint32(req.Payload[2])<<8 | uint32(req.Payload[3]))
						gotExit = true
						exitCh <- code
					}
					if req.WantReply {
						_ = req.Reply(false, nil)
					}
				}
				if !gotExit {
					close(exitCh)
				}
			}()
			if ok, err := ch.SendRequest("exec", true, ssh.Marshal(&struct{ Command string }{Command: cmdLine})); err != nil || !ok {
				_ = ch.Close()
				reqWG.Wait()
				_ = c.rawConn.SetDeadline(time.Time{})
				c.reset()
				return false
			}
			out, readErr := io.ReadAll(ch)
			_ = ch.Close()
			reqWG.Wait()
			_ = c.rawConn.SetDeadline(time.Time{})
			exitCode, hasExit := <-exitCh
			if readErr != nil || !hasExit || exitCode != wantExit {
				c.reset()
				return false
			}
			if !strings.Contains(string(out), wantSub) {
				t.Fatalf("client %d exec(%q) output = %q, want substring %q", c.id, cmdLine, out, wantSub)
			}
			return true
		}

		for step := range steps {
			switch ctrl.IntN(4) {
			case 0:
				vnet.HealAll()
			case 1:
				victim := clients[ctrl.IntN(len(clients))]
				vnet.Isolate(victim.hostAddr)
			case 2:
				victim := clients[ctrl.IntN(len(clients))]
				if ctrl.IntN(2) == 0 {
					vnet.SetPartition(victim.hostAddr, srvAddr, true)
				} else {
					vnet.SetPartition(srvAddr, victim.hostAddr, true)
				}
			case 3:
				victim := clients[ctrl.IntN(len(clients))]
				vnet.Rejoin(victim.hostAddr)
			}

			if step%3 == 1 {
				srv.SetEcho(step%2 == 0)
			}

			for _, c := range clients {
				op := c.rng.IntN(5)
				ok := false
				label := ""
				switch op {
				case 0:
					label = "shell-show"
					mode := c.mode
					if mode == "" {
						mode = "exec"
					}
					if c.rng.IntN(2) == 0 {
						ok = runShellCommand(c, "show version", "TestOS 1.0\r\nUptime 5d", mode, "")
					} else {
						ok = runShellCommand(c, "show running-config", "hostname edge-01", mode, "")
					}
				case 1:
					label = "shell-mode"
					switch c.mode {
					case "", "exec":
						if c.rng.IntN(3) == 0 {
							ok = runShellCommand(c, "enable", "% Bad secrets", "exec", "wrong-secret")
						} else {
							ok = runShellCommand(c, "enable", "", "priv", "en-s3cret")
						}
					case "priv":
						if c.rng.IntN(2) == 0 {
							ok = runShellCommand(c, "configure terminal", "", "config", "cfg-s3cret")
						} else {
							ok = runShellCommand(c, "disable", "", "exec", "")
						}
					case "config":
						ok = runShellCommand(c, "end", "", "priv", "")
					}
				case 2:
					label = "shell-chunks-or-hop"
					mode := c.mode
					if mode == "" {
						mode = "exec"
					}
					if mode != "config" && c.rng.IntN(2) == 0 {
						ok = runShellCommand(c, "jump config", "", "config", "cfg-s3cret")
					} else {
						ok = runShellCommand(c, "show tech", "section-1\r\nsection-2", mode, "")
					}
				case 3:
					label = "exec-req"
					if c.rng.IntN(2) == 0 {
						ok = runExecRequest(c, "exec status", 0, "status=ok user="+c.user)
					} else {
						ok = runExecRequest(c, "exec fail", 7, "diagnostic error\r\n")
					}
				case 4:
					label = "close-hook"
					if ensureShell(c) {
						_ = c.rawConn.SetDeadline(time.Now().Add(400 * time.Millisecond))
						_ = c.writeSegmented("abort-conn\r\n")
						_, _ = io.Copy(io.Discard, c.stdout)
						c.reset()
						ok = true
					}
				}
				synctest.Wait()
				res.trace = append(res.trace, fmt.Sprintf("s=%d|c=%d|%s=%v|m=%s",
					step, c.id, label, ok, c.mode))
			}

			time.Sleep(5 * time.Millisecond)
			synctest.Wait()
		}

		for _, c := range clients {
			c.reset()
		}
		vnet.HealAll()
		srv.SetEcho(true)
		vnet.SetStreamConfig(wiretest.StreamConfig{
			MinDelay:       time.Millisecond,
			MaxDelay:       2 * time.Millisecond,
			MinSegment:     64,
			MaxSegment:     256,
			DisconnectRate: 0,
		})
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()

		for _, c := range clients {
			if !runExecRequest(c, "exec status", 0, "status=ok user="+c.user) {
				t.Fatalf("healed client %d (%s) failed exec status", c.id, c.user)
			}
			if !runExecRequest(c, "exec fail", 7, "diagnostic error\r\n") {
				t.Fatalf("healed client %d (%s) failed exec exit-status 7", c.id, c.user)
			}
			if !runShellCommand(c, "enable", "% Bad secrets", "exec", "bad-pw") {
				t.Fatalf("healed client %d failed bad enable password check", c.id)
			}
			if !runShellCommand(c, "enable", "", "priv", "en-s3cret") {
				t.Fatalf("healed client %d failed enable transition", c.id)
			}
			if !runShellCommand(c, "configure terminal", "", "config", "cfg-s3cret") {
				t.Fatalf("healed client %d failed config transition", c.id)
			}
			if !runShellCommand(c, "hostname edge-01", "", "config", "") {
				t.Fatalf("healed client %d failed config command", c.id)
			}
			if !runShellCommand(c, "show running-config", "mode=config", "config", "") {
				t.Fatalf("healed client %d failed delayed hook in config mode", c.id)
			}
			if !runShellCommand(c, "end", "", "priv", "") {
				t.Fatalf("healed client %d failed end transition", c.id)
			}
			if !runShellCommand(c, "disable", "", "exec", "") {
				t.Fatalf("healed client %d failed disable transition", c.id)
			}
			c.reset()
			synctest.Wait()
		}

		cmds := srv.Commands()
		// Concurrent SSH sessions unblocked by HealAll/Rejoin can allocate
		// Command.Seq before running their hook outside s.mu and record in
		// swapped order; verify exact 1..N Seq coverage and arrival order.
		bySeq := slices.Clone(cmds)
		slices.SortFunc(bySeq, func(a, b sshtest.Command) int {
			return cmp.Compare(a.Seq, b.Seq)
		})
		for i, cmd := range bySeq {
			if cmd.Seq != i+1 {
				t.Fatalf("sorted Commands()[%d].Seq = %d, want %d", i, cmd.Seq, i+1)
			}
			if cmd.ReceivedAt.IsZero() || (i > 0 && cmd.ReceivedAt.Before(bySeq[i-1].ReceivedAt)) {
				t.Fatalf("sorted Commands()[%d].ReceivedAt = %v out of order", i, cmd.ReceivedAt)
			}
			if strings.Contains(cmd.Line, "s3cret") || strings.Contains(cmd.Line, "bad-pw") || strings.Contains(cmd.Line, "wrong-secret") {
				t.Fatalf("enable password leaked into recorded Commands()[%d]: %+v", i, cmd)
			}
		}
		for i := range cmds {
			cmds[i].ReceivedAt = time.Time{}
		}

		res.commands = cmds
		res.netStats = vnet.StreamStats()
		res.lnStats = ln.Stats()

		closeStart := time.Now()
		srv.Close()
		_ = vnet.Close()
		if d := time.Since(closeStart); d != 0 {
			t.Fatalf("SSH Close waited %v virtual time, want 0", d)
		}
	})

	return res
}

// commandsBySession drops server-wide Seq and stably groups commands by
// SessionID. Concurrent SSH connections can coalesce back-to-back writes on a
// PipeConn (for example SSH_MSG_NEWKEYS + SSH_MSG_SERVICE_REQUEST), shifting
// FaultConn's per-Read jitter draws across runs and swapping arrival order
// between sessions unblocked by HealAll/Rejoin without changing per-session
// behavior.
func commandsBySession(cmds []sshtest.Command) []sshtest.Command {
	out := slices.Clone(cmds)
	for i := range out {
		out[i].Seq = 0
	}
	slices.SortStableFunc(out, func(a, b sshtest.Command) int {
		return cmp.Compare(a.SessionID, b.SessionID)
	})
	return out
}

func checkSSHChaosSeed(t *testing.T, seed uint64, steps int) {
	t.Helper()
	r1 := runSSHDST(t, seed, steps, false)
	r2 := runSSHDST(t, seed, steps, false)
	if r1.netStats != r2.netStats || r1.lnStats != r2.lnStats {
		t.Fatalf("seed %d SSH StreamStats diverged:\nrun1=(net=%+v, ln=%+v)\nrun2=(net=%+v, ln=%+v)",
			seed, r1.netStats, r1.lnStats, r2.netStats, r2.lnStats)
	}
	c1 := commandsBySession(r1.commands)
	c2 := commandsBySession(r2.commands)
	if !slices.Equal(c1, c2) {
		t.Fatalf("seed %d SSH Commands() diverged (len %d vs %d):\nrun1=%+v\nrun2=%+v",
			seed, len(c1), len(c2), c1, c2)
	}
	if !slices.Equal(r1.trace, r2.trace) {
		t.Fatalf("seed %d SSH trace diverged:\nrun1=%v\nrun2=%v", seed, r1.trace, r2.trace)
	}
}

func TestDSTSSHChaos(t *testing.T) {
	silenceStdLog(t)

	t.Run("SeedReplayAndChaosRapid", func(t *testing.T) {
		rapid.Check(t, func(rt *rapid.T) {
			seed := rapid.Uint64().Draw(rt, "seed")
			steps := rapid.IntRange(6, 12).Draw(rt, "steps")
			checkSSHChaosSeed(t, seed, steps)
		})
	})

	// Disconnects and jitter can race concurrent x/crypto/ssh goroutines
	// (client EOF/reset vs server runShell reading the same virtual instant),
	// so assert safety and heal-recovery invariants rather than exact replay.
	t.Run("DisconnectAndJitterChaosRapid", func(t *testing.T) {
		rapid.Check(t, func(rt *rapid.T) {
			seed := rapid.Uint64().Draw(rt, "seed")
			steps := rapid.IntRange(6, 12).Draw(rt, "steps")
			_ = runSSHDST(t, seed, steps, true)
		})
	})

	t.Run("ConcurrentClientGoroutines", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(20261227)
			defer vnet.Close()
			vnet.SetStreamConfig(wiretest.StreamConfig{
				MinDelay:          time.Millisecond,
				MaxDelay:          2 * time.Millisecond,
				MaxJitter:         time.Millisecond,
				MinSegment:        48,
				MaxSegment:        256,
				DisconnectRate:    0.25,
				MinDisconnectByte: 1800,
				MaxDisconnectByte: 4200,
				ResetRate:         0.50,
			})

			ln := vnet.MustListen("tcp", "10.0.0.1:2222")
			srv := sshtest.NewUnstartedServer(nil)
			srv.Listener = ln
			srv.SetModes(dstSSHModes())
			srv.SetUser("ops", "s3cr3t")
			srv.SetOutput("show version", "TestOS 1.0")
			srv.SetOnCommand(func(e *sshtest.Exchange) {
				if strings.HasPrefix(e.Line, "ping ") {
					e.Delay = 2 * time.Millisecond
					e.Output = "pong " + strings.TrimPrefix(e.Line, "ping ")
				}
			})
			srv.Start()
			defer srv.Close()

			var wg sync.WaitGroup
			for cid := range 4 {
				wg.Add(1)
				go func(cid int) {
					defer wg.Done()
					hRng := &pcgReader{rng: rand.New(rand.NewPCG(99, uint64(cid+1)))}
					clientIP := fmt.Sprintf("10.0.2.%d:0", cid+1)
					wantTag := fmt.Sprintf("c%d-ok", cid)
					succeeded := false

					for attempt := range 10 {
						if attempt == 5 {
							ln.SetConfig(wiretest.StreamConfig{
								MinDelay:   time.Millisecond,
								MaxDelay:   2 * time.Millisecond,
								MinSegment: 16,
								MaxSegment: 128,
							})
						}
						raw, err := vnet.DialFromContext(context.Background(), "tcp", clientIP, srv.Addr)
						if err != nil {
							continue
						}
						_ = raw.SetDeadline(time.Now().Add(600 * time.Millisecond))
						cfg := srv.ClientConfig("ops", "s3cr3t")
						cfg.Rand = hRng
						sc, chans, reqs, err := ssh.NewClientConn(raw, srv.Addr, cfg)
						if err != nil {
							_ = raw.Close()
							continue
						}
						cli := ssh.NewClient(sc, chans, reqs)

						execSess, err := cli.NewSession()
						if err != nil {
							_ = cli.Close()
							continue
						}
						execOut, err := execSess.CombinedOutput("ping " + wantTag)
						_ = execSess.Close()
						if err != nil || !strings.Contains(string(execOut), "pong "+wantTag) {
							_ = cli.Close()
							continue
						}

						shSess, err := cli.NewSession()
						if err != nil {
							_ = cli.Close()
							continue
						}
						in, err := shSess.StdinPipe()
						if err != nil {
							_ = shSess.Close()
							_ = cli.Close()
							continue
						}
						var out bytes.Buffer
						shSess.Stdout = &out
						if err := shSess.Shell(); err != nil {
							_ = shSess.Close()
							_ = cli.Close()
							continue
						}
						_, _ = io.WriteString(in, "enable\r\nen-s3cret\r\nping "+wantTag+"\r\n")
						_ = in.Close()
						waitErr := shSess.Wait()
						_ = cli.Close()
						if waitErr == nil && strings.Contains(out.String(), "sw1#") && strings.Contains(out.String(), "pong "+wantTag) {
							succeeded = true
							break
						}
					}
					if !succeeded {
						t.Errorf("concurrent SSH client %d failed to complete shell+exec workflow", cid)
					}
				}(cid)
			}
			wg.Wait()
		})
	})
}

func FuzzDSTSSHChaos(f *testing.F) {
	f.Add(uint64(1), uint8(6))
	f.Add(uint64(3563), uint8(10))
	f.Add(uint64(20261227), uint8(8))
	f.Add(uint64(0x55229911), uint8(10))
	f.Add(uint64(1428330728), uint8(3))
	f.Add(uint64(36917945986), uint8(4))
	f.Add(uint64(536600742459), uint8(4))
	f.Fuzz(func(t *testing.T, seed uint64, rawSteps uint8) {
		silenceStdLog(t)
		steps := 6 + int(rawSteps%7)
		checkSSHChaosSeed(t, seed, steps)
	})
}
