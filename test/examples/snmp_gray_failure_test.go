package examples_test

import (
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/snmptest"
	"github.com/amikai/antlion/wiretest"
	"github.com/gosnmp/gosnmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	snmpOIDSysDescr = "1.3.6.1.2.1.1.1.0"
	snmpOIDSysName  = "1.3.6.1.2.1.1.5.0"
)

func TestSNMPGrayFailureMicroburstAndPartialHeal(t *testing.T) {
	prePeer := snmpNewInitializedGoSNMP(t, 40*time.Millisecond, 0)
	prePrimary := snmpNewInitializedGoSNMP(t, 40*time.Millisecond, 1)
	preBackup := snmpNewInitializedGoSNMP(t, 40*time.Millisecond, 0)
	preWitness := snmpNewInitializedGoSNMP(t, 40*time.Millisecond, 0)

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(20261224)
		t.Cleanup(func() { _ = vnet.Close() })

		primaryAddr := snmpStartAgent(t, vnet, "10.0.1.1:16100", "primary-router", "primary-agent")
		backupAddr := snmpStartAgent(t, vnet, "10.0.1.2:16100", "backup-router", "backup-agent")
		witnessAddr := snmpStartAgent(t, vnet, "10.0.1.3:16100", "witness-router", "witness-agent")

		env := &snmpTestEnv{
			vnet:        vnet,
			appHost:     &net.IPAddr{IP: net.ParseIP("10.0.0.10")},
			primaryAddr: primaryAddr,
			backupAddr:  backupAddr,
			witnessAddr: witnessAddr,
			peerProbe:   snmpBindVirtual(t, vnet, prePeer, "10.0.1.1", backupAddr.String()),
			appPrimary:  snmpBindVirtual(t, vnet, prePrimary, "10.0.0.10", primaryAddr.String()),
			appBackup:   snmpBindVirtual(t, vnet, preBackup, "10.0.0.10", backupAddr.String()),
			appWitness:  snmpBindVirtual(t, vnet, preWitness, "10.0.0.10", witnessAddr.String()),
		}

		env.verifyAsymmetricFailover(t)
		env.verifyHeldDuplicateMicroburst(t)
		env.verifyPartialHeal(t)
	})
}

type snmpTestEnv struct {
	vnet        *wiretest.Net
	appHost     *net.IPAddr
	primaryAddr net.Addr
	backupAddr  net.Addr
	witnessAddr net.Addr
	peerProbe   *gosnmp.GoSNMP
	appPrimary  *gosnmp.GoSNMP
	appBackup   *gosnmp.GoSNMP
	appWitness  *gosnmp.GoSNMP
}

func (e *snmpTestEnv) verifyAsymmetricFailover(t *testing.T) {
	t.Helper()
	e.vnet.SetLinkPacketConfig(e.appHost, e.primaryAddr, wiretest.PacketConfig{
		DropRate: 1.0,
	})
	e.vnet.SetLinkPacketConfig(e.appHost, e.backupAddr, wiretest.PacketConfig{
		MinDelay: 2 * time.Millisecond,
		MaxDelay: 2 * time.Millisecond,
	})

	peerVal, err := snmpGetOctetString(t, e.peerProbe, snmpOIDSysName)
	require.NoError(t, err)
	assert.Equal(t, []byte("backup-agent"), peerVal)

	val, source, err := e.queryWithFailover(t, snmpOIDSysName)
	require.NoError(t, err)
	assert.Equal(t, "backup", source)
	assert.Equal(t, []byte("backup-agent"), val)
}

func (e *snmpTestEnv) verifyHeldDuplicateMicroburst(t *testing.T) {
	t.Helper()
	dupsBefore := e.vnet.PacketStats().Duplicated
	e.vnet.SetLinkPacketConfig(e.backupAddr, e.appBackup.Conn.LocalAddr(), wiretest.PacketConfig{
		MinDelay: 2 * time.Millisecond,
		MaxDelay: 2 * time.Millisecond,
		DupRate:  1.0,
	})
	e.vnet.Hold(e.backupAddr, e.appBackup.Conn.LocalAddr())
	_, err := e.appBackup.Get([]string{snmpOIDSysDescr})
	require.Error(t, err)
	assert.Equal(t, dupsBefore+1, e.vnet.PacketStats().Duplicated)
	assert.Equal(t, 2, e.vnet.HeldPackets())

	e.vnet.ClearLinkPacketConfig(e.backupAddr, e.appBackup.Conn.LocalAddr())
	deliveredBefore := e.vnet.PacketStats().Delivered
	released := e.vnet.Release(e.backupAddr, e.appBackup.Conn.LocalAddr())
	assert.Equal(t, 2, released)
	assert.Equal(t, 0, e.vnet.HeldPackets())

	e.vnet.SetLinkPacketConfig(e.appHost, e.backupAddr, wiretest.PacketConfig{MinDelay: 5 * time.Millisecond})
	freshVal, err := snmpGetOctetString(t, e.appBackup, snmpOIDSysName)
	require.NoError(t, err)
	assert.Equal(t, []byte("backup-agent"), freshVal)

	require.Equal(t, deliveredBefore+4, e.vnet.PacketStats().Delivered)
	require.Zero(t, e.vnet.InFlightPackets())
}

func (e *snmpTestEnv) verifyPartialHeal(t *testing.T) {
	t.Helper()
	e.vnet.ClearLinkPacketConfig(e.appHost, e.primaryAddr)
	e.vnet.SetPartition(e.appHost, e.primaryAddr, true)
	e.vnet.Isolate(e.witnessAddr)
	e.vnet.Heal(e.primaryAddr)

	priVal, err := snmpGetOctetString(t, e.appPrimary, snmpOIDSysName)
	require.NoError(t, err)
	assert.Equal(t, []byte("primary-agent"), priVal)

	partBefore := e.vnet.PacketStats().Partitioned
	_, err = e.appWitness.Get([]string{snmpOIDSysName})
	require.Error(t, err)
	assert.Greater(t, e.vnet.PacketStats().Partitioned, partBefore)
}

func (e *snmpTestEnv) queryWithFailover(t *testing.T, oid string) ([]byte, string, error) {
	t.Helper()
	if val, err := snmpGetOctetString(t, e.appPrimary, oid); err == nil {
		return val, "primary", nil
	}
	val, err := snmpGetOctetString(t, e.appBackup, oid)
	if err != nil {
		return nil, "", err
	}
	return val, "backup", nil
}

func snmpGetOctetString(t *testing.T, cli *gosnmp.GoSNMP, oid string) ([]byte, error) {
	t.Helper()
	pkt, err := cli.Get([]string{oid})
	if err != nil {
		return nil, err
	}
	require.Len(t, pkt.Variables, 1)
	val, ok := pkt.Variables[0].Value.([]byte)
	require.True(t, ok, "unexpected SNMP value type %T", pkt.Variables[0].Value)
	return val, nil
}

func snmpStartAgent(t *testing.T, vnet *wiretest.Net, addr, sysDescr, sysName string) net.Addr {
	t.Helper()
	conn := vnet.MustListenPacket("udp", addr)
	agent := snmptest.NewUnstartedAgent(t)
	agent.PacketConn = conn
	agent.Set(snmpOIDSysDescr, snmptest.OctetString(sysDescr))
	agent.Set(snmpOIDSysName, snmptest.OctetString(sysName))
	agent.Start()
	t.Cleanup(agent.Close)
	return conn.LocalAddr()
}

func snmpBindVirtual(t *testing.T, vnet *wiretest.Net, cli *gosnmp.GoSNMP, localIP, remoteAddr string) *gosnmp.GoSNMP {
	t.Helper()
	conn, err := vnet.DialFromContext(t.Context(), "udp", localIP+":0", remoteAddr)
	require.NoError(t, err)
	cli.Context = t.Context()
	cli.Conn = conn
	t.Cleanup(func() { _ = conn.Close() })
	return cli
}

// gosnmp only initializes internal buffers and request IDs inside Connect, which opens an OS socket and must run outside synctest.
func snmpNewInitializedGoSNMP(t *testing.T, timeout time.Duration, retries int) *gosnmp.GoSNMP {
	t.Helper()
	cli := &gosnmp.GoSNMP{
		Target:    "127.0.0.1",
		Port:      16100,
		Community: "public",
		Version:   gosnmp.Version2c,
		Timeout:   timeout,
		Retries:   retries,
		Context:   t.Context(),
	}
	require.NoError(t, cli.Connect())
	require.NoError(t, cli.Conn.Close())
	cli.Conn = nil
	return cli
}
