package mqtt_test

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/amikai/testkit/wiretest"
	v5 "github.com/eclipse/paho.golang/packets"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	comqtt "github.com/wind-c/comqtt/v2/mqtt"
	"github.com/wind-c/comqtt/v2/mqtt/hooks/auth"
	redisstore "github.com/wind-c/comqtt/v2/mqtt/hooks/storage/redis"
	"github.com/wind-c/comqtt/v2/mqtt/listeners"
)

// The README offers the Redis hook as "persistent storage". It stores a message
// that waits for a subscriber under the ID of the client that published it, and
// without its packet ID. After a restart the broker looks up the session by that
// ID, so the message never reaches the subscriber, although the publisher has the
// PUBACK. MQTT 5, 4.1: the session state in the server includes "QoS 1 and QoS 2
// messages pending transmission to the Client".
func TestComqttQueuedMessageSurvivesRestart(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in wind-c/comqtt v2.6.8, https://github.com/wind-c/comqtt/issues/243: messages queued for an offline subscriber are lost when a broker with the Redis hook restarts")
	}
	store := miniredis.RunT(t)
	start := func() (*comqtt.Server, func() net.Conn) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		server := startComqtt(t, ln, store.Addr())
		return server, func() net.Conn {
			conn, err := net.Dial("tcp", ln.Addr().String())
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })
			return conn
		}
	}

	server, dial := start()
	subscriber := connectV5(t, dial(), "subscriber", v5.Connect{KeepAlive: 60, Properties: keepSession()})
	subscriber.subscribe("home")
	subscriber.disconnect()
	publisher := connectV5(t, dial(), "publisher", v5.Connect{KeepAlive: 60, CleanStart: true})
	publisher.publish("home", "alarm", 1, nil)
	time.Sleep(100 * time.Millisecond) // the broker stores the message shortly after the PUBACK
	require.NoError(t, server.Close())

	server, dial = start()
	defer server.Close()
	subscriber = connectV5(t, dial(), "subscriber", v5.Connect{KeepAlive: 60, Properties: keepSession()})
	require.Equal(t, []string{"alarm"}, subscriber.received())
}

// MQTT 5, 3.1.2.10: the server closes the connection when it receives nothing
// "within one and a half times the Keep Alive time period". The broker multiplies
// in 16 bits. With a Keep Alive of 43691 seconds the result is 0, so it closes the
// connection at once. Every value above 43690 gives a limit that is too short.
func TestComqttLongKeepAlive(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in wind-c/comqtt v2.6.8, not reported yet: a Keep Alive above 43690 seconds overflows, so the broker closes healthy connections early")
	}
	synctest.Test(t, func(t *testing.T) {
		dial := comqttOnVirtualNetwork(t)
		client := connectV5(t, dial(), "sensor", v5.Connect{KeepAlive: 43700, CleanStart: true})
		time.Sleep(time.Minute)
		client.write(v5.PINGREQ, &v5.Pingreq{})
		require.IsType(t, &v5.Pingresp{}, client.read().Content)
	})
}

// MQTT-3.3.4-9: "The Server MUST NOT send more than Receive Maximum QoS 1 and QoS
// 2 PUBLISH packets for which it has not received PUBACK, PUBCOMP, or PUBREC with
// a Reason Code of 128 or greater from the Client." The broker gives the client a
// free slot whenever the client finishes a QoS 2 message of its own.
func TestComqttReceiveMaximumWithOwnQoS2(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in wind-c/comqtt v2.6.8, not reported yet: a client that publishes with QoS 2 gets more unacknowledged messages than its Receive Maximum")
	}
	synctest.Test(t, func(t *testing.T) {
		dial := comqttOnVirtualNetwork(t)
		receiveMaximum := uint16(1)
		client := connectV5(t, dial(), "client", v5.Connect{KeepAlive: 60, CleanStart: true, Properties: &v5.Properties{ReceiveMaximum: &receiveMaximum}})
		client.subscribe("home")
		publisher := connectV5(t, dial(), "publisher", v5.Connect{KeepAlive: 60, CleanStart: true})
		publisher.publish("home", "first", 1, nil)
		require.Equal(t, "first", string(client.read().Content.(*v5.Publish).Payload)) // no PUBACK

		client.publish("other", "from the client", 2, nil)
		publisher.publish("home", "second", 1, nil)
		require.Empty(t, client.received(), "the first message has no PUBACK yet")
	})
}

// MQTT-3.3.2-5: "If the Message Expiry Interval has passed and the Server has not
// managed to start onward delivery to a matching subscriber, then it MUST delete
// the copy of the message for that subscriber." The broker forgets the expiry of
// each message that has to wait for a free Receive Maximum slot, and then sends it
// with its full original interval.
func TestComqttExpiryBehindReceiveMaximum(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in wind-c/comqtt v2.6.8, not reported yet: an offline client later gets expired messages, once more messages wait than its Receive Maximum")
	}
	synctest.Test(t, func(t *testing.T) {
		dial := comqttOnVirtualNetwork(t)
		receiveMaximum := uint16(1)
		properties := keepSession()
		properties.ReceiveMaximum = &receiveMaximum
		client := connectV5(t, dial(), "door", v5.Connect{KeepAlive: 60, Properties: properties})
		client.subscribe("home")
		client.disconnect()

		publisher := connectV5(t, dial(), "publisher", v5.Connect{KeepAlive: 60, CleanStart: true})
		expiry := uint32(2)
		publisher.publish("home", "unlock 1", 1, &v5.Properties{MessageExpiry: &expiry})
		publisher.publish("home", "unlock 2", 1, &v5.Properties{MessageExpiry: &expiry})
		time.Sleep(30 * time.Second)

		client = connectV5(t, dial(), "door", v5.Connect{KeepAlive: 60, Properties: properties})
		client.write(v5.PINGREQ, &v5.Pingreq{}) // the broker sends waiting messages after it handled a packet
		require.Empty(t, client.received(), "all messages expired 28 seconds ago")
	})
}

// MQTT 5, 4.3.3: QoS 2 is for use "when neither loss nor duplication of messages
// are acceptable". If the publisher's connection breaks before the broker has sent
// the PUBREC, the broker does not deliver the message, but remembers its packet ID.
// The publisher sends the message again, as it must, and the broker confirms it as
// a duplicate. Nobody ever gets the message.
func TestComqttQoS2AfterBrokenConnection(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in wind-c/comqtt v2.6.8, https://github.com/wind-c/comqtt/issues/246: a QoS 2 message is confirmed but never delivered when the publisher's connection breaks before the PUBREC")
	}
	synctest.Test(t, func(t *testing.T) {
		dial := comqttOnVirtualNetwork(t)
		subscriber := connectV5(t, dial(), "subscriber", v5.Connect{KeepAlive: 60, CleanStart: true})
		subscriber.subscribe("home")

		publisher := connectV5(t, dial(), "publisher", v5.Connect{KeepAlive: 60, Properties: keepSession()})
		message := &v5.Publish{Topic: "home", Payload: []byte("alarm"), QoS: 2, PacketID: 1, Properties: &v5.Properties{}}
		publisher.write(v5.PUBLISH, message)
		publisher.conn.Close()
		time.Sleep(time.Second)

		publisher = connectV5(t, dial(), "publisher", v5.Connect{KeepAlive: 60, Properties: keepSession()})
		message.Duplicate = true
		publisher.write(v5.PUBLISH, message)
		publisher.write(v5.PUBREL, &v5.Pubrel{PacketID: 1, Properties: &v5.Properties{}})
		for {
			if pubcomp, ok := publisher.read().Content.(*v5.Pubcomp); ok {
				require.Zero(t, pubcomp.ReasonCode)
				break
			}
		}
		require.Equal(t, []string{"alarm"}, subscriber.received())
	})
}

// MQTT 5, 4.9: "The send quota is incremented by 1" with each PUBACK, and the
// broker may send as long as the quota is not zero. The broker counts the quota
// without a lock around the decision to send or to queue. When a PUBACK arrives
// while another client publishes, a slot gets lost. Soon none is left, and the
// subscriber gets no more messages, although it has confirmed all of them.
func TestComqttReceiveMaximumStall(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in wind-c/comqtt v2.6.8, https://github.com/wind-c/comqtt/issues/247: a subscriber with Receive Maximum 1 stops getting messages under load, although it confirms each one")
	}
	dial := comqttOnLoopback(t)
	receiveMaximum := uint16(1)
	subscriber := connectV5(t, dial(), "subscriber", v5.Connect{KeepAlive: 60, CleanStart: true, Properties: &v5.Properties{ReceiveMaximum: &receiveMaximum}})
	subscriber.subscribe("home")
	const total = 3000
	published := publishNumbers(t, dial(), "home", total)

	received := make(map[string]bool)
	for len(received) < total && subscriber.receiveAndConfirm(received) {
	}
	require.NoError(t, <-published)
	require.Equal(t, total, len(received))
}

// MQTT 5, 4.1.0-1: "The Client and Server MUST NOT discard the Session State while
// the Network Connection is open", and after that the session lasts for the Session
// Expiry Interval. When a client comes back and the connection breaks before the
// CONNACK, the broker throws the session away. The client loses its subscriptions
// and all waiting messages.
func TestComqttSessionAfterBrokenReconnect(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in wind-c/comqtt v2.6.8, https://github.com/wind-c/comqtt/issues/244: a session with its subscriptions and messages is gone after one reconnect that breaks before the CONNACK")
	}
	synctest.Test(t, func(t *testing.T) {
		dial := comqttOnVirtualNetwork(t)
		subscriber := connectV5(t, dial(), "subscriber", v5.Connect{KeepAlive: 60, Properties: keepSession()})
		subscriber.subscribe("home")
		subscriber.disconnect()
		publisher := connectV5(t, dial(), "publisher", v5.Connect{KeepAlive: 60, CleanStart: true})
		publisher.publish("home", "alarm", 1, nil)

		broken := &clientV5{t: t, conn: dial()}
		broken.write(v5.CONNECT, &v5.Connect{ProtocolName: "MQTT", ProtocolVersion: 5, ClientID: "subscriber", KeepAlive: 60, Properties: keepSession()})
		broken.conn.Close()
		time.Sleep(time.Second)

		subscriber = connectV5(t, dial(), "subscriber", v5.Connect{KeepAlive: 60, Properties: keepSession()})
		require.Equal(t, []string{"alarm"}, subscriber.received())
	})
}

// MQTT 5, 4.3.2: QoS 1 "ensures that the message arrives at the receiver at least
// once". While the broker moves a session to a new connection, there is a moment
// when it finds no client for the subscription. It drops each message that arrives
// then, although the publisher gets a PUBACK.
func TestComqttMessagesDuringReconnect(t *testing.T) {
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in wind-c/comqtt v2.6.8, https://github.com/wind-c/comqtt/issues/245: QoS 1 messages published while the subscriber reconnects to its session are lost")
	}
	dial := comqttOnLoopback(t)
	connect := v5.Connect{KeepAlive: 60, Properties: keepSession()}
	subscriber := connectV5(t, dial(), "subscriber", connect)
	subscriber.subscribe("home")
	const total = 5000
	published := publishNumbers(t, dial(), "home", total)

	received := make(map[string]bool)
	reconnect := time.Now().Add(5 * time.Millisecond)
	for len(received) < total {
		if time.Now().After(reconnect) {
			subscriber.write(v5.DISCONNECT, &v5.Disconnect{Properties: &v5.Properties{}})
			subscriber.conn.Close()
			subscriber = connectV5(t, dial(), "subscriber", connect)
			reconnect = time.Now().Add(5 * time.Millisecond)
		}
		if !subscriber.receiveAndConfirm(received) {
			break
		}
	}
	require.NoError(t, <-published)
	require.Equal(t, total, len(received))
}

// startComqtt serves a broker on ln, with the Redis hook if redisAddr is set.
func startComqtt(t *testing.T, ln net.Listener, redisAddr string) *comqtt.Server {
	t.Helper()
	server := comqtt.New(&comqtt.Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	require.NoError(t, server.AddHook(new(auth.AllowHook), nil))
	if redisAddr != "" {
		require.NoError(t, server.AddHook(new(redisstore.Hook), &redisstore.Options{Options: &redis.Options{Addr: redisAddr}}))
	}
	require.NoError(t, server.AddListener(listeners.NewNet("test", ln)))
	require.NoError(t, server.Serve())
	return server
}

// comqttOnVirtualNetwork starts a broker on a virtual network and returns a
// function that connects to it.
func comqttOnVirtualNetwork(t *testing.T) func() net.Conn {
	t.Helper()
	vnet := wiretest.NewNet(1)
	server := startComqtt(t, vnet.MustListen("tcp", "10.0.0.1:1883"), "")
	t.Cleanup(func() {
		server.Close()
		vnet.Close()
	})
	return func() net.Conn {
		conn, err := vnet.DialContext(t.Context(), "tcp", "10.0.0.1:1883")
		require.NoError(t, err)
		return conn
	}
}

// comqttOnLoopback is for the bugs that need real parallel connections.
func comqttOnLoopback(t *testing.T) func() net.Conn {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := startComqtt(t, ln, "")
	t.Cleanup(func() { server.Close() })
	return func() net.Conn {
		conn, err := net.Dial("tcp", ln.Addr().String())
		require.NoError(t, err)
		return conn
	}
}

func keepSession() *v5.Properties {
	expiry := uint32(3600)
	return &v5.Properties{SessionExpiryInterval: &expiry}
}

// clientV5 is a bare MQTT 5 client that sends only what a test asks for.
type clientV5 struct {
	t        *testing.T
	conn     net.Conn
	packetID uint16
	early    []*v5.ControlPacket // came before the CONNACK
}

func connectV5(t *testing.T, conn net.Conn, clientID string, connect v5.Connect) *clientV5 {
	t.Helper()
	c := &clientV5{t: t, conn: conn}
	connect.ProtocolName, connect.ProtocolVersion, connect.ClientID = "MQTT", 5, clientID
	if connect.Properties == nil {
		connect.Properties = &v5.Properties{}
	}
	c.write(v5.CONNECT, &connect)
	packet := c.read()
	for packet.Type == v5.PUBLISH { // the broker sometimes sends messages before the CONNACK
		c.early = append(c.early, packet)
		packet = c.read()
	}
	require.Zero(t, packet.Content.(*v5.Connack).ReasonCode)
	return c
}

func (c *clientV5) write(packetType byte, content v5.Packet) {
	c.t.Helper()
	packet := v5.NewControlPacket(packetType)
	packet.Content = content
	_, err := packet.WriteTo(c.conn)
	require.NoError(c.t, err)
}

func (c *clientV5) read() *v5.ControlPacket {
	c.t.Helper()
	require.NoError(c.t, c.conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	packet, err := v5.ReadPacket(c.conn)
	require.NoError(c.t, err)
	return packet
}

func (c *clientV5) subscribe(topic string) {
	c.t.Helper()
	c.packetID++
	c.write(v5.SUBSCRIBE, &v5.Subscribe{PacketID: c.packetID, Properties: &v5.Properties{}, Subscriptions: []v5.SubOptions{{Topic: topic, QoS: 1}}})
	require.IsType(c.t, &v5.Suback{}, c.read().Content)
}

// publish returns when the broker has confirmed the message.
func (c *clientV5) publish(topic, payload string, qos byte, properties *v5.Properties) {
	c.t.Helper()
	if properties == nil {
		properties = &v5.Properties{}
	}
	c.packetID++
	c.write(v5.PUBLISH, &v5.Publish{Topic: topic, Payload: []byte(payload), QoS: qos, PacketID: c.packetID, Properties: properties})
	if qos == 1 {
		require.IsType(c.t, &v5.Puback{}, c.read().Content)
		return
	}
	require.IsType(c.t, &v5.Pubrec{}, c.read().Content)
	c.write(v5.PUBREL, &v5.Pubrel{PacketID: c.packetID, Properties: &v5.Properties{}})
	require.IsType(c.t, &v5.Pubcomp{}, c.read().Content)
}

// received returns the messages that arrive until nothing comes for a second. It
// does not confirm them.
func (c *clientV5) received() []string {
	var payloads []string
	for {
		_ = c.conn.SetReadDeadline(time.Now().Add(time.Second))
		packet, err := v5.ReadPacket(c.conn)
		if err != nil {
			return payloads
		}
		if publish, ok := packet.Content.(*v5.Publish); ok {
			payloads = append(payloads, string(publish.Payload))
		}
	}
}

// receiveAndConfirm reads one packet and confirms it if it is a message. It returns
// false when nothing comes for three seconds.
func (c *clientV5) receiveAndConfirm(received map[string]bool) bool {
	c.t.Helper()
	var packet *v5.ControlPacket
	if len(c.early) > 0 {
		packet, c.early = c.early[0], c.early[1:]
	} else {
		var err error
		require.NoError(c.t, c.conn.SetReadDeadline(time.Now().Add(3*time.Second)))
		if packet, err = v5.ReadPacket(c.conn); err != nil {
			return false
		}
	}
	if publish, ok := packet.Content.(*v5.Publish); ok {
		received[string(publish.Payload)] = true
		c.write(v5.PUBACK, &v5.Puback{PacketID: publish.PacketID, Properties: &v5.Properties{}})
	}
	return true
}

// publishNumbers publishes total different messages in the background and waits for
// the PUBACK of each one. The channel gets the result.
func publishNumbers(t *testing.T, conn net.Conn, topic string, total uint16) <-chan error {
	t.Helper()
	connectV5(t, conn, "publisher", v5.Connect{KeepAlive: 60, CleanStart: true})
	require.NoError(t, conn.SetReadDeadline(time.Time{}))
	result := make(chan error, 1)
	go func() {
		result <- func() error {
			for id := uint16(1); id <= total; id++ {
				packet := v5.NewControlPacket(v5.PUBLISH)
				packet.Content = &v5.Publish{Topic: topic, Payload: fmt.Append(nil, id), QoS: 1, PacketID: id, Properties: &v5.Properties{}}
				if _, err := packet.WriteTo(conn); err != nil {
					return err
				}
				if _, err := v5.ReadPacket(conn); err != nil {
					return err
				}
			}
			return nil
		}()
	}()
	return result
}

func (c *clientV5) disconnect() {
	c.t.Helper()
	c.write(v5.DISCONNECT, &v5.Disconnect{Properties: &v5.Properties{}})
	_, _ = v5.ReadPacket(c.conn) // the broker closes the connection
	c.conn.Close()
}
