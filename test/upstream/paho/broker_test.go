package paho_test

import (
	"net"
	"net/url"
	"sync"
	"sync/atomic"

	"github.com/amikai/antlion/wiretest/explore"
	"github.com/eclipse/paho.golang/packets"
)

func mustURL(raw string) *url.URL {
	u, err := url.Parse(raw)
	if err != nil {
		panic(err)
	}
	return u
}

type brokerSession struct {
	qos2Pending map[uint16]string
}

type brokerHooks struct {
	connRecvMax uint16
	onPubQoS1   func(x *explore.T, pub *packets.Publish, commit func(), conn net.Conn) bool
}

type mqttV5Broker struct {
	x          *explore.T
	ln         net.Listener
	hooks      brokerHooks
	mu         sync.Mutex
	closed     bool
	conns      map[net.Conn]struct{}
	sessions   map[string]*brokerSession
	committed  map[string]int
	connCount  atomic.Int64
	pingCounts map[int64]int64
	wg         sync.WaitGroup
}

func startMQTTV5Broker(x *explore.T, ln net.Listener, hooks brokerHooks) *mqttV5Broker {
	b := &mqttV5Broker{
		x:          x,
		ln:         ln,
		hooks:      hooks,
		conns:      make(map[net.Conn]struct{}),
		sessions:   make(map[string]*brokerSession),
		committed:  make(map[string]int),
		pingCounts: make(map[int64]int64),
	}
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		for {
			raw, err := ln.Accept()
			if err != nil {
				return
			}
			b.mu.Lock()
			if b.closed {
				b.mu.Unlock()
				_ = raw.Close()
				return
			}
			b.conns[raw] = struct{}{}
			b.mu.Unlock()
			id := b.connCount.Add(1)
			b.wg.Add(1)
			go func(c net.Conn, connID int64) {
				defer b.wg.Done()
				b.serveConn(c, connID)
			}(raw, id)
		}
	}()
	return b
}

func (b *mqttV5Broker) Close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	_ = b.ln.Close()
	for c := range b.conns {
		_ = c.Close()
	}
	b.mu.Unlock()
	b.wg.Wait()
}

func (b *mqttV5Broker) PayloadCount(payload string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.committed[payload]
}

func (b *mqttV5Broker) PingCount(connID int64) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.pingCounts[connID]
}

func (b *mqttV5Broker) serveConn(raw net.Conn, connID int64) {
	conn := packets.NewThreadSafeConn(raw)
	defer func() {
		b.mu.Lock()
		delete(b.conns, raw)
		b.mu.Unlock()
		_ = raw.Close()
	}()

	cpkt, err := packets.ReadPacket(conn)
	if err != nil || cpkt.Type != packets.CONNECT {
		return
	}
	cp := cpkt.Content.(*packets.Connect)
	clientID := cp.ClientID

	b.mu.Lock()
	sess, existed := b.sessions[clientID]
	sessionPresent := false
	if cp.CleanStart || !existed {
		sess = &brokerSession{qos2Pending: make(map[uint16]string)}
		b.sessions[clientID] = sess
	} else {
		sessionPresent = true
	}
	b.mu.Unlock()

	props := &packets.Properties{}
	if b.hooks.connRecvMax > 0 {
		rm := b.hooks.connRecvMax
		props.ReceiveMaximum = &rm
	}
	ca := &packets.Connack{
		SessionPresent: sessionPresent,
		ReasonCode:     packets.ConnackSuccess,
		Properties:     props,
	}
	if _, err := ca.WriteTo(conn); err != nil {
		return
	}

	for {
		pkt, err := packets.ReadPacket(conn)
		if err != nil {
			return
		}
		switch pkt.Type {
		case packets.PINGREQ:
			b.mu.Lock()
			b.pingCounts[connID]++
			b.mu.Unlock()
			_, _ = packets.NewControlPacket(packets.PINGRESP).WriteTo(conn)

		case packets.SUBSCRIBE:
			sub := pkt.Content.(*packets.Subscribe)
			reasons := make([]byte, len(sub.Subscriptions))
			for i, s := range sub.Subscriptions {
				reasons[i] = s.QoS
			}
			sa := &packets.Suback{PacketID: sub.PacketID, Reasons: reasons, Properties: &packets.Properties{}}
			_, _ = sa.WriteTo(conn)

		case packets.UNSUBSCRIBE:
			unsub := pkt.Content.(*packets.Unsubscribe)
			reasons := make([]byte, len(unsub.Topics))
			ua := &packets.Unsuback{PacketID: unsub.PacketID, Reasons: reasons, Properties: &packets.Properties{}}
			_, _ = ua.WriteTo(conn)

		case packets.PUBLISH:
			pub := pkt.Content.(*packets.Publish)
			payload := string(pub.Payload)
			switch pub.QoS {
			case 0:
				b.mu.Lock()
				b.committed[payload]++
				b.mu.Unlock()
			case 1:
				commit := func() {
					b.mu.Lock()
					b.committed[payload]++
					b.mu.Unlock()
				}
				if b.hooks.onPubQoS1 != nil && b.hooks.onPubQoS1(b.x, pub, commit, conn) {
					continue
				}
				commit()
				pa := &packets.Puback{PacketID: pub.PacketID, Properties: &packets.Properties{}}
				_, _ = pa.WriteTo(conn)
			case 2:
				b.mu.Lock()
				sess.qos2Pending[pub.PacketID] = payload
				b.mu.Unlock()
				pr := &packets.Pubrec{PacketID: pub.PacketID, Properties: &packets.Properties{}}
				_, _ = pr.WriteTo(conn)
			}

		case packets.PUBREL:
			pr := pkt.Content.(*packets.Pubrel)
			b.mu.Lock()
			payload, known := sess.qos2Pending[pr.PacketID]
			if known {
				delete(sess.qos2Pending, pr.PacketID)
				b.committed[payload]++
			}
			b.mu.Unlock()
			pc := &packets.Pubcomp{PacketID: pr.PacketID, Properties: &packets.Properties{}}
			if !known {
				pc.ReasonCode = 0x92
			}
			_, _ = pc.WriteTo(conn)

		case packets.DISCONNECT:
			return
		}
	}
}
