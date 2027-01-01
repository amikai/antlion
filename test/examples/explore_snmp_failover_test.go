package examples_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/amikai/antlion/snmptest"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
	"github.com/amikai/antlion/wiretest/pcapng"
	"github.com/gosnmp/gosnmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const pinnedSNMPFailoverPlan = "udp:10.0.0.10->10.0.1.1:16100@1=drop,udp:10.0.0.10->10.0.1.2:16100@1=drop"

func TestExploreSNMPFailover(t *testing.T) {
	startAgent := func(x *explore.T, vnet *wiretest.Net, addr, sysDescr, sysName string) net.Addr {
		conn := vnet.MustListenPacket("udp", addr)
		agent := snmptest.NewUnstartedAgent(x)
		agent.PacketConn = conn
		agent.Set(snmpOIDSysDescr, snmptest.OctetString(sysDescr))
		agent.Set(snmpOIDSysName, snmptest.OctetString(sysName))
		agent.Start()
		x.Cleanup(agent.Close)
		return conn.LocalAddr()
	}

	bindClient := func(x *explore.T, vnet *wiretest.Net, cli *gosnmp.GoSNMP, localIP, remoteAddr string) *gosnmp.GoSNMP {
		conn, err := vnet.DialFromContext(x.Context(), "udp", localIP+":0", remoteAddr)
		if err != nil {
			x.Fatal(err)
		}
		cli.Context = x.Context()
		cli.Conn = conn
		x.Cleanup(func() {
			_ = conn.Close()
			cli.Conn = nil
		})
		return cli
	}

	runScenario := func(t *testing.T, primaryRetries, backupRetries int, obs wiretest.Observer) func(x *explore.T) {
		t.Helper()
		// Pre-initialize GoSNMP outside synctest bubbles (see snmpNewInitializedGoSNMP),
		// isolated per subtest with fixed Retries.
		prePrimary := snmpNewInitializedGoSNMP(t, 40*time.Millisecond, primaryRetries)
		preBackup := snmpNewInitializedGoSNMP(t, 40*time.Millisecond, backupRetries)
		return func(x *explore.T) {
			failedOver := x.Goal("failed-over-to-backup")
			retriedPrimary := x.Goal("retried-on-primary")

			vnet := wiretest.NewNet(20261231)
			x.Cleanup(func() { _ = vnet.Close() })
			if obs != nil {
				remove := vnet.AddObserver(obs)
				x.Cleanup(remove)
			}

			primaryAddr := startAgent(x, vnet, "10.0.1.1:16100", "primary-router", "primary-agent")
			backupAddr := startAgent(x, vnet, "10.0.1.2:16100", "backup-router", "backup-agent")

			x.HookPackets(vnet, explore.WithPacketServers(primaryAddr, backupAddr))

			primary := bindClient(x, vnet, prePrimary, "10.0.0.10", primaryAddr.String())
			backup := bindClient(x, vnet, preBackup, "10.0.0.10", backupAddr.String())

			val, source, err := snmpQueryFailover(primary, backup, snmpOIDSysName)
			if err != nil {
				x.Fatalf("failover query failed (primaryRetries=%d backupRetries=%d): %v", primaryRetries, backupRetries, err)
			}
			if source == "primary" {
				if string(val) != "primary-agent" {
					x.Fatalf("primary returned %q, want primary-agent", val)
				}
				if x.InjectedFaults() > 0 {
					retriedPrimary.Reach()
				}
			} else {
				failedOver.Reach()
				if string(val) != "backup-agent" {
					x.Fatalf("backup returned %q, want backup-agent", val)
				}
			}
		}
	}

	t.Run("FindsMinimalTwoFaultCounterexample", func(t *testing.T) {
		// With Retries=0 on both primary and backup, the client survives any
		// single packet loss (a 1-fault check passes) but fails on a 2-fault
		// combination across primary and backup.
		_, err := explore.Check(t, runScenario(t, 0, 0, nil), explore.WithMaxFaults(2))
		require.Error(t, err)

		var expErr *explore.Error
		require.ErrorAs(t, err, &expErr)
		require.Len(t, expErr.Failures, 1)

		f := expErr.Failures[0]
		assert.Equal(t, explore.FailureAssertion, f.Kind)
		assert.Equal(t, 2, f.Plan.Len(), "expected minimal 2-fault counterexample, got plan %s", f.Plan)
		assert.Equal(t, pinnedSNMPFailoverPlan, f.Plan.String())
		t.Logf("minimal counterexample:\n%s", expErr.Error())
	})

	t.Run("ReplayRegression", func(t *testing.T) {
		// Buggy config still fails on the pinned 2-fault plan.
		_, err := explore.Check(t, runScenario(t, 0, 0, nil), explore.WithReplay(pinnedSNMPFailoverPlan))
		require.Error(t, err)

		// Adding a retry on backup lets both scheduled fault steps fire
		// (primary@1 drops and fails over; backup@1 drops and retries to
		// succeed). Attach wiretest/pcapng explicitly to record the replay.
		replayPCAP := filepath.Join(t.TempDir(), "snmp-replay.pcapng")
		f, err := os.Create(replayPCAP)
		require.NoError(t, err)
		pw := pcapng.NewWriter(
			f,
			pcapng.WithComment("plan: "+pinnedSNMPFailoverPlan),
			pcapng.WithFilter(func(ev wiretest.TraceEvent) bool {
				return ev.Kind != wiretest.TracePacketDelivered
			}),
		)

		rep := explore.Replay(t, pinnedSNMPFailoverPlan, runScenario(t, 0, 1, pw))
		require.NoError(t, pw.Flush())
		require.NoError(t, f.Close())
		assert.True(t, rep.Replay)
		assert.Equal(t, 1, rep.Runs)
		assertValidSNMPPCAPNG(t, replayPCAP)
	})

	t.Run("PassesWithRetriesAndFailover", func(t *testing.T) {
		// With Retries=1 on both primary and backup, the client survives every
		// 0-, 1-, and 2-fault packet drop plan while proving both retry and
		// backup failover branches execute.
		rep := explore.Run(t, runScenario(t, 1, 1, nil), explore.WithMaxFaults(2), explore.WithMaxPerSite(2))
		assert.Greater(t, rep.FaultPlans, 0)
		assert.Greater(t, rep.Sometimes["retried-on-primary"].TrueCount, 0)
		assert.Greater(t, rep.Sometimes["failed-over-to-backup"].TrueCount, 0)
		t.Logf("explored runs=%d faultPlans=%d discovered=%d retried=%d failover=%d",
			rep.Runs,
			rep.FaultPlans,
			rep.DiscoveredPlans,
			rep.Sometimes["retried-on-primary"].TrueCount,
			rep.Sometimes["failed-over-to-backup"].TrueCount,
		)
	})
}

func snmpQueryFailover(primary, backup *gosnmp.GoSNMP, oid string) ([]byte, string, error) {
	if pkt, err := primary.Get([]string{oid}); err == nil && len(pkt.Variables) == 1 {
		if val, ok := pkt.Variables[0].Value.([]byte); ok {
			return val, "primary", nil
		}
	}
	pkt, err := backup.Get([]string{oid})
	if err != nil {
		return nil, "", err
	}
	if len(pkt.Variables) != 1 {
		return nil, "", errors.New("unexpected variable count")
	}
	val, ok := pkt.Variables[0].Value.([]byte)
	if !ok {
		return nil, "", errors.New("unexpected SNMP value type")
	}
	return val, "backup", nil
}

func assertValidSNMPPCAPNG(t *testing.T, path string) {
	t.Helper()
	data, err := readPCAPNGBlocks(path)
	require.NoError(t, err)
	require.NotEmpty(t, data.epbs, "expected at least one Enhanced Packet Block in %s", path)

	foundSNMP := false
	for _, pkt := range data.epbs {
		if bytes.Contains(pkt, []byte("public")) {
			foundSNMP = true
			break
		}
	}
	assert.True(t, foundSNMP, "expected SNMP payload containing community 'public' in %s", path)
}

type examplePCAPNG struct {
	epbs [][]byte
}

func readPCAPNGBlocks(path string) (examplePCAPNG, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return examplePCAPNG{}, err
	}
	var out examplePCAPNG
	hasSHB, hasIDB := false, false
	for off := 0; off < len(raw); {
		if off+12 > len(raw) {
			return examplePCAPNG{}, errors.New("truncated pcapng block header")
		}
		blockType := binary.LittleEndian.Uint32(raw[off : off+4])
		blockLen := int(binary.LittleEndian.Uint32(raw[off+4 : off+8]))
		if blockLen < 12 || blockLen%4 != 0 || off+blockLen > len(raw) {
			return examplePCAPNG{}, errors.New("invalid pcapng block length")
		}
		if int(binary.LittleEndian.Uint32(raw[off+blockLen-4:off+blockLen])) != blockLen {
			return examplePCAPNG{}, errors.New("pcapng block trailer length mismatch")
		}
		switch blockType {
		case 0x0A0D0D0A:
			if blockLen < 28 {
				return examplePCAPNG{}, errors.New("truncated SHB block")
			}
			hasSHB = true
		case 0x00000001:
			if blockLen < 20 {
				return examplePCAPNG{}, errors.New("truncated IDB block")
			}
			hasIDB = true
		case 0x00000006:
			if blockLen < 32 {
				return examplePCAPNG{}, errors.New("truncated EPB block")
			}
			capLen := binary.LittleEndian.Uint32(raw[off+20 : off+24])
			if uint64(capLen) > uint64(blockLen-32) {
				return examplePCAPNG{}, errors.New("EPB capture length exceeds block bounds")
			}
			out.epbs = append(out.epbs, raw[off+28:off+28+int(capLen)])
		}
		off += blockLen
	}
	if !hasSHB || !hasIDB {
		return examplePCAPNG{}, errors.New("missing SHB or IDB block")
	}
	return out, nil
}
