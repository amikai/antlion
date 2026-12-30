package shifu_test

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/edgenesis/shifu/pkg/deviceshifu/deviceshifubase"
	"github.com/edgenesis/shifu/pkg/deviceshifu/deviceshifumqtt"
	"github.com/edgenesis/shifu/pkg/k8s/api/v1alpha1"
	mochi "github.com/mochi-co/mqtt/server"
	"github.com/mochi-co/mqtt/server/listeners"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func startMochiBroker(t *testing.T, addr string) *mochi.Server {
	t.Helper()
	srv := mochi.NewServer(nil)
	tcp := listeners.NewTCP("t1", addr)
	if err := srv.AddListener(tcp, nil); err != nil {
		t.Fatalf("add mqtt listener on %s: %v", addr, err)
	}
	if err := srv.Serve(); err != nil {
		t.Fatalf("serve mqtt broker: %v", err)
	}
	return srv
}

func publishMQTTMessage(t *testing.T, brokerAddr, topic, payload string) {
	t.Helper()
	opts := mqtt.NewClientOptions().
		AddBroker("tcp://" + brokerAddr).
		SetClientID("test-publisher-" + time.Now().Format("150405.000000")).
		SetAutoReconnect(false)
	c := mqtt.NewClient(opts)
	tok := c.Connect()
	if !tok.WaitTimeout(3*time.Second) || tok.Error() != nil {
		t.Fatalf("publisher connect: %v", tok.Error())
	}
	defer c.Disconnect(100)
	ptok := c.Publish(topic, 1, false, payload)
	if !ptok.WaitTimeout(3*time.Second) || ptok.Error() != nil {
		t.Fatalf("publisher publish: %v", ptok.Error())
	}
}

// TestDeviceShifuMQTTLostSubscriptionsAfterBrokerReconnect reproduces
// pkg/deviceshifu/deviceshifumqtt/deviceshifumqtt.go:80-109, 134-152.
//
// deviceshifumqtt.New uses paho's default CleanSession=true and
// AutoReconnect=true, subscribes only once inside New(), and sets
// opts.OnConnect = connectHandler (which only logs "Connected"). After a
// broker restart, paho auto-reconnects with CleanSession=true (clearing all
// broker-side subscriptions) and DeviceShifu NEVER re-subscribes. All future
// MQTT messages are permanently lost and HTTP GET returns stale data forever.
func TestDeviceShifuMQTTLostSubscriptionsAfterBrokerReconnect(t *testing.T) {
	skipUpstreamBug(t, "deviceshifumqtt subscribes only in New() with CleanSession=true and never re-subscribes in OnConnect")

	// Pick a free loopback TCP port for our restartable MQTT broker.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("pick free port: %v", err)
	}
	brokerAddr := ln.Addr().String()
	_ = ln.Close()

	broker := startMochiBroker(t, brokerAddr)

	proto := v1alpha1.ProtocolMQTT
	ed := &v1alpha1.EdgeDevice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "mqtt-dev",
			Namespace: "default",
		},
		Spec: v1alpha1.EdgeDeviceSpec{
			Protocol: &proto,
			Address:  strPtr(brokerAddr),
		},
	}

	kcPath, closeK8s := startFakeK8sEdgeDeviceServer(t, ed)
	defer closeK8s()

	const topic = "factory/line1/temp"
	cfgDir := writeConfigMapDir(t, map[string]string{
		"driverProperties": "driverSku: mock\ndriverImage: mock\n",
		"instructions":     "instructions:\n  temp:\n    protocolPropertyList:\n      MQTTTopic: " + topic + "\n",
		"telemetries":      "telemetrySettings:\n  telemetryUpdateIntervalInMilliseconds: 60000\n",
	})

	ds, err := deviceshifumqtt.New(&deviceshifubase.DeviceShifuMetaData{
		Name:           "mqtt-dev",
		Namespace:      "default",
		ConfigFilePath: cfgDir,
		KubeConfigPath: kcPath,
	})
	if err != nil {
		_ = broker.Close()
		t.Fatalf("deviceshifumqtt.New: %v", err)
	}

	stopCh := make(chan struct{})
	defer close(stopCh)
	if err := ds.Start(stopCh); err != nil {
		_ = broker.Close()
		t.Fatalf("ds.Start: %v", err)
	}
	defer func() { _ = ds.Stop() }()

	// Wait for HTTP server on :8080.
	for i := 0; i < 30; i++ {
		if resp, err := http.Get("http://127.0.0.1:8080/health"); err == nil {
			_ = resp.Body.Close()
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	getTemp := func() string {
		resp, err := http.Get("http://127.0.0.1:8080/temp")
		if err != nil {
			t.Fatalf("GET /temp: %v", err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		var ret deviceshifumqtt.ReturnBody
		if err := json.Unmarshal(b, &ret); err != nil {
			t.Fatalf("unmarshal /temp: %v (raw=%q)", err, string(b))
		}
		return ret.MQTTMessage
	}

	// 1. Before restart: publish "21.5C" and confirm DeviceShifu receives it.
	publishMQTTMessage(t, brokerAddr, topic, "21.5C")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if getTemp() == "21.5C" {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if got := getTemp(); got != "21.5C" {
		_ = broker.Close()
		t.Fatalf("initial message not received: got %q, want %q", got, "21.5C")
	}

	// 2. Restart the MQTT broker on the same port (simulating transient broker restart).
	_ = broker.Close()
	time.Sleep(150 * time.Millisecond)
	broker2 := startMochiBroker(t, brokerAddr)
	defer func() { _ = broker2.Close() }()

	// Wait until DeviceShifu's paho client auto-reconnects to broker2.
	reconnectDeadline := time.Now().Add(5 * time.Second)
	reconnected := false
	for time.Now().Before(reconnectDeadline) {
		if _, ok := broker2.Clients.Get("mqtt-dev"); ok {
			reconnected = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !reconnected {
		t.Fatalf("DeviceShifu MQTT client did not auto-reconnect to restarted broker within 5s")
	}

	// 3. Publish fresh reading "88.0C" after reconnect.
	publishMQTTMessage(t, brokerAddr, topic, "88.0C")
	time.Sleep(500 * time.Millisecond)

	if got := getTemp(); got != "88.0C" {
		t.Fatalf("after broker restart and auto-reconnect, GET /temp returned stale %q instead of %q: "+
			"deviceshifumqtt.go:80-109 subscribes only in New() with CleanSession=true and never re-subscribes in OnConnect",
			got, "88.0C")
	}
}
