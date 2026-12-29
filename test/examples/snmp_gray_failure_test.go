package examples_test

import (
	"context"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/snmptest"
	"github.com/amikai/testkit/wiretest"
	"github.com/gosnmp/gosnmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	snmpOIDSysDescr   = "1.3.6.1.2.1.1.1.0"
	snmpOIDSysName    = "1.3.6.1.2.1.1.5.0"
	snmpReadCommunity = "public"
)

func snmpNewInitializedGoSNMP(t *testing.T, timeout time.Duration, retries int) *gosnmp.GoSNMP {
	t.Helper()
	cli := &gosnmp.GoSNMP{
		Target:    "127.0.0.1",
		Port:      16100,
		Community: snmpReadCommunity,
		Version:   gosnmp.Version2c,
		Timeout:   timeout,
		Retries:   retries,
		Context:   context.Background(),
	}
	require.NoError(t, cli.Connect())
	require.NoError(t, cli.Conn.Close())
	cli.Conn = nil
	return cli
}

func TestSNMPGrayFailureMicroburstAndPartialHeal(t *testing.T) {
	prePeer := snmpNewInitializedGoSNMP(t, 40*time.Millisecond, 0)
	prePrimary := snmpNewInitializedGoSNMP(t, 40*time.Millisecond, 1)
	preBackup := snmpNewInitializedGoSNMP(t, 40*time.Millisecond, 0)
	preWitness := snmpNewInitializedGoSNMP(t, 40*time.Millisecond, 0)

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(20261224)
		defer vnet.Close()

		startAgent := func(addr, sysDescr, sysName string) (*snmptest.Agent, *wiretest.PacketEndpoint) {
			conn := vnet.MustListenPacket("udp", addr)
			agent := snmptest.NewUnstartedAgent(t)
			agent.Conn = conn
			agent.Set(snmpOIDSysDescr, snmptest.OctetString(sysDescr))
			agent.Set(snmpOIDSysName, snmptest.OctetString(sysName))
			agent.Start()
			return agent, conn
		}

		primary, primaryConn := startAgent("10.0.1.1:16100", "primary-router", "primary-agent")
		defer primary.Close()
		backup, backupConn := startAgent("10.0.1.2:16100", "backup-router", "backup-agent")
		defer backup.Close()
		witness, witnessConn := startAgent("10.0.1.3:16100", "witness-router", "witness-agent")
		defer witness.Close()

		bindVirtual := func(cli *gosnmp.GoSNMP, localIP, remoteAddr string) *gosnmp.GoSNMP {
			conn, err := vnet.DialFromContext(context.Background(), "udp", localIP+":0", remoteAddr)
			require.NoError(t, err)
			cli.Conn = conn
			return cli
		}

		appHost := &net.IPAddr{IP: net.ParseIP("10.0.0.10")}
		primaryAddr := primaryConn.LocalAddr()
		backupAddr := backupConn.LocalAddr()
		witnessAddr := witnessConn.LocalAddr()

		vnet.SetLinkPacketConfig(appHost, primaryAddr, wiretest.PacketConfig{
			DropRate: 1.0,
		})
		vnet.SetLinkPacketConfig(appHost, backupAddr, wiretest.PacketConfig{
			MinDelay: 2 * time.Millisecond,
			MaxDelay: 2 * time.Millisecond,
		})

		peerProbe := bindVirtual(prePeer, "10.0.1.1", backupAddr.String())
		defer peerProbe.Conn.Close()
		peerPkt, err := peerProbe.Get([]string{snmpOIDSysName})
		require.NoError(t, err)
		require.Len(t, peerPkt.Variables, 1)
		assert.Equal(t, []byte("backup-agent"), peerPkt.Variables[0].Value)

		appPrimary := bindVirtual(prePrimary, "10.0.0.10", primaryAddr.String())
		defer appPrimary.Conn.Close()
		appBackup := bindVirtual(preBackup, "10.0.0.10", backupAddr.String())
		defer appBackup.Conn.Close()
		appWitness := bindVirtual(preWitness, "10.0.0.10", witnessAddr.String())
		defer appWitness.Conn.Close()

		queryWithFailover := func(oid string) ([]byte, string, error) {
			if pkt, qerr := appPrimary.Get([]string{oid}); qerr == nil && len(pkt.Variables) == 1 {
				return pkt.Variables[0].Value.([]byte), "primary", nil
			}
			pkt, qerr := appBackup.Get([]string{oid})
			if qerr != nil {
				return nil, "", qerr
			}
			return pkt.Variables[0].Value.([]byte), "backup", nil
		}

		val, source, err := queryWithFailover(snmpOIDSysName)
		require.NoError(t, err)
		assert.Equal(t, "backup", source)
		assert.Equal(t, []byte("backup-agent"), val)

		dupsBefore := vnet.PacketStats().Duplicated
		vnet.SetLinkPacketConfig(backupAddr, appBackup.Conn.LocalAddr(), wiretest.PacketConfig{
			MinDelay: 2 * time.Millisecond,
			MaxDelay: 2 * time.Millisecond,
			DupRate:  1.0,
		})
		vnet.Hold(backupAddr, appBackup.Conn.LocalAddr())
		_, err = appBackup.Get([]string{snmpOIDSysDescr})
		require.Error(t, err)
		assert.Equal(t, dupsBefore+1, vnet.PacketStats().Duplicated)
		assert.Equal(t, 2, vnet.HeldPackets())

		vnet.ClearLinkPacketConfig(backupAddr, appBackup.Conn.LocalAddr())
		deliveredBefore := vnet.PacketStats().Delivered
		released := vnet.Release(backupAddr, appBackup.Conn.LocalAddr())
		assert.Equal(t, 2, released)
		assert.Equal(t, 0, vnet.HeldPackets())

		vnet.SetLinkPacketConfig(appHost, backupAddr, wiretest.PacketConfig{MinDelay: 5 * time.Millisecond})
		freshPkt, err := appBackup.Get([]string{snmpOIDSysName})
		require.NoError(t, err)
		require.Len(t, freshPkt.Variables, 1)
		assert.Equal(t, []byte("backup-agent"), freshPkt.Variables[0].Value)

		require.Equal(t, deliveredBefore+4, vnet.PacketStats().Delivered)
		require.Zero(t, vnet.InFlightPackets())

		vnet.ClearLinkPacketConfig(appHost, primaryAddr)
		vnet.SetPartition(appHost, primaryAddr, true)
		vnet.Isolate(witnessAddr)
		vnet.Heal(primaryAddr)

		priPkt, err := appPrimary.Get([]string{snmpOIDSysName})
		require.NoError(t, err)
		require.Len(t, priPkt.Variables, 1)
		assert.Equal(t, []byte("primary-agent"), priPkt.Variables[0].Value)

		partBefore := vnet.PacketStats().Partitioned
		_, err = appWitness.Get([]string{snmpOIDSysName})
		require.Error(t, err)
		assert.Greater(t, vnet.PacketStats().Partitioned, partBefore)
	})
}
