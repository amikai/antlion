package snmp_test

import (
	"errors"
	"testing"
	"time"

	"github.com/gosnmp/gosnmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/amikai/antlion/snmptest"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/explore"
)

var (
	pinnedSNMPDogfoodTwoDropPlan = explore.MustPlan(
		explore.Step{Site: "udp:10.0.0.10->10.0.1.1:16100", At: 1, Action: "drop"},
		explore.Step{Site: "udp:10.0.0.10->10.0.1.2:16100", At: 1, Action: "drop"},
	)
	pinnedSNMPDogfoodDupPlan     = explore.MustPlan(explore.Step{Site: "udp:10.0.1.1:16100->10.0.0.10", At: 1, Action: "dup:2ms"})
	pinnedSNMPDogfoodDropDupPlan = explore.MustPlan(
		explore.Step{Site: "udp:10.0.0.10->10.0.1.1:16100", At: 1, Action: "drop"},
		explore.Step{Site: "udp:10.0.1.1:16100->10.0.0.10", At: 1, Action: "dup:2ms"},
	)
)

func TestExploreDogfoodGoSNMPFailover(t *testing.T) {
	runScenario := func(t *testing.T, primaryRetries, backupRetries int) func(x *explore.T) {
		t.Helper()
		// NOTE: gosnmp.Connect() opens a real UDP socket to initialize internal state,
		// so it must be prepared outside the synctest bubble (same as gosnmp_wiretest_test.go).
		prePrimary := newInitializedGoSNMP(t, 40*time.Millisecond, primaryRetries)
		preBackup := newInitializedGoSNMP(t, 40*time.Millisecond, backupRetries)

		return func(x *explore.T) {
			usedBackup := x.Goal("failed-over-to-backup")
			retriedPrimary := x.Goal("succeeded-on-primary-after-fault")
			survivedDup := x.Goal("survived-duplicate-packet")

			vnet := wiretest.NewNet(1)
			x.Cleanup(func() { _ = vnet.Close() })

			startAgent := func(addr, sysName, sysDescr string) *wiretest.PacketEndpoint {
				conn := vnet.MustListenPacket("udp", addr)
				agent := snmptest.NewUnstartedAgent(x)
				agent.PacketConn = conn
				agent.Set(oidSysName, snmptest.OctetString(sysName))
				agent.Set(oidSysDescr, snmptest.OctetString(sysDescr))
				agent.Start()
				return conn
			}

			primaryConn := startAgent("10.0.1.1:16100", "primary-agent", "primary-router")
			backupConn := startAgent("10.0.1.2:16100", "backup-agent", "backup-router")

			x.HookPackets(vnet,
				explore.WithPacketServers(primaryConn.LocalAddr(), backupConn.LocalAddr()),
				explore.WithPacketFaults(
					explore.PacketDrop(),
					explore.PacketDuplicate(2*time.Millisecond),
				),
			)

			bind := func(cli *gosnmp.GoSNMP, remote string) *gosnmp.GoSNMP {
				conn, err := vnet.DialFromContext(x.Context(), "udp", "10.0.0.10:0", remote)
				if err != nil {
					x.Fatalf("dial %s: %v", remote, err)
				}
				cli.SetRequestID(1)
				cli.SetMsgID(1)
				cli.Context = x.Context()
				cli.Conn = conn
				x.Cleanup(func() {
					_ = conn.Close()
					cli.Conn = nil
					cli.Context = nil
				})
				return cli
			}

			appPrimary := bind(prePrimary, primaryConn.LocalAddr().String())
			appBackup := bind(preBackup, backupConn.LocalAddr().String())

			name, descr, source, err := snmpDogfoodQueryPairWithFailover(appPrimary, appBackup)
			if err != nil {
				x.Fatalf("both primary and backup failed (primaryRetries=%d backupRetries=%d): %v",
					primaryRetries, backupRetries, err)
			}

			if source == "primary" {
				if name != "primary-agent" || descr != "primary-router" {
					x.Fatalf("unexpected primary pair: name=%q descr=%q", name, descr)
				}
				retriedPrimary.ReachIf(x.InjectedFaults() > 0)
				survivedDup.ReachIf(vnet.PacketStats().Duplicated > 0 && vnet.InFlightPackets() == 0)
				return
			}

			if name != "backup-agent" || descr != "backup-router" {
				x.Fatalf("unexpected backup pair: name=%q descr=%q", name, descr)
			}
			usedBackup.Reach()
			survivedDup.ReachIf(vnet.PacketStats().Duplicated > 0 && vnet.InFlightPackets() == 0)
		}
	}

	t.Run("FindsMinimalTwoFaultCounterexample", func(t *testing.T) {
		_, err := explore.Check(t, runScenario(t, 0, 0), explore.WithMaxFaults(2), explore.WithMaxPerSite(2))
		require.Error(t, err)

		var expErr *explore.Error
		require.ErrorAs(t, err, &expErr)
		require.Len(t, expErr.Failures, 1)

		f := expErr.Failures[0]
		assert.Equal(t, explore.FailureAssertion, f.Kind)
		assert.Equal(t, 2, f.Plan.Len(), "expected minimal 2-fault counterexample, got plan %s", f.Plan)
		assert.True(t, f.Plan.Equal(pinnedSNMPDogfoodTwoDropPlan), "got plan %s, want %s", f.Plan, pinnedSNMPDogfoodTwoDropPlan)
	})

	t.Run("ReplayRegression", func(t *testing.T) {
		// Buggy Retries=0 config still fails on the pinned 2-drop plan.
		_, err := explore.Check(t, runScenario(t, 0, 0), explore.WithReplay(pinnedSNMPDogfoodTwoDropPlan))
		require.Error(t, err)

		// Adding one retry on backup lets primary fail over and backup recover.
		repFailover := explore.Replay(t, pinnedSNMPDogfoodTwoDropPlan, runScenario(t, 0, 1))
		assert.True(t, repFailover.Replay)
		assert.Equal(t, 1, repFailover.Runs)
		assert.Greater(t, repFailover.Sometimes["failed-over-to-backup"].TrueCount, 0)

		// A delayed duplicate of the first reply arrives before the second Get;
		// gosnmp must discard the stale RequestID and return the matching sysDescr.
		repDup := explore.Replay(t, pinnedSNMPDogfoodDupPlan, runScenario(t, 1, 1))
		assert.True(t, repDup.Replay)
		assert.Equal(t, 1, repDup.Runs)
		assert.Greater(t, repDup.Sometimes["succeeded-on-primary-after-fault"].TrueCount, 0)
		assert.Greater(t, repDup.Sometimes["survived-duplicate-packet"].TrueCount, 0)

		// Combined drop on attempt 1 + duplicate on the retried reply also converges.
		repDropDup := explore.Replay(t, pinnedSNMPDogfoodDropDupPlan, runScenario(t, 1, 1))
		assert.True(t, repDropDup.Replay)
		assert.Equal(t, 1, repDropDup.Runs)
		assert.Greater(t, repDropDup.Sometimes["succeeded-on-primary-after-fault"].TrueCount, 0)
		assert.Greater(t, repDropDup.Sometimes["survived-duplicate-packet"].TrueCount, 0)
	})

	t.Run("PassesWithDropAndDuplicate", func(t *testing.T) {
		rep := explore.Run(t, runScenario(t, 1, 1), explore.WithMaxFaults(2), explore.WithMaxPerSite(2))
		assert.Greater(t, rep.FaultPlans, 0)
		assert.Greater(t, rep.Sometimes["succeeded-on-primary-after-fault"].TrueCount, 0)
		assert.Greater(t, rep.Sometimes["failed-over-to-backup"].TrueCount, 0)
		assert.Greater(t, rep.Sometimes["survived-duplicate-packet"].TrueCount, 0)
		t.Logf("explore summary: runs=%d faultPlans=%d discovered=%d truncated=%v goals=%+v",
			rep.Runs, rep.FaultPlans, rep.DiscoveredPlans, rep.Truncated, rep.Sometimes)
	})
}

func snmpDogfoodQueryPairWithFailover(primary, backup *gosnmp.GoSNMP) (name, descr, source string, err error) {
	if name, descr, err = snmpDogfoodQueryPair(primary); err == nil {
		return name, descr, "primary", nil
	}
	name, descr, err = snmpDogfoodQueryPair(backup)
	if err != nil {
		return "", "", "", err
	}
	return name, descr, "backup", nil
}

func snmpDogfoodQueryPair(cli *gosnmp.GoSNMP) (name, descr string, err error) {
	name, err = snmpDogfoodGetString(cli, oidSysName)
	if err != nil {
		return "", "", err
	}
	// Let any 2ms delayed duplicate from the first reply land in the UDP
	// receive queue before issuing the follow-up Get on the same socket.
	time.Sleep(3 * time.Millisecond)
	descr, err = snmpDogfoodGetString(cli, oidSysDescr)
	if err != nil {
		return "", "", err
	}
	return name, descr, nil
}

func snmpDogfoodGetString(cli *gosnmp.GoSNMP, oid string) (string, error) {
	pkt, err := cli.Get([]string{oid})
	if err != nil {
		return "", err
	}
	if len(pkt.Variables) != 1 {
		return "", errors.New("unexpected variable count")
	}
	val, ok := pkt.Variables[0].Value.([]byte)
	if !ok {
		return "", errors.New("unexpected SNMP value type")
	}
	return string(val), nil
}
