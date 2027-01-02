package pahomqtt_test

import (
	"net"
	"sync"
	"time"

	"github.com/eclipse/paho.mqtt.golang/packets"
)

type miniBroker struct {
	ln        net.Listener
	mu        sync.Mutex
	conns     map[net.Conn]struct{}
	accepts   int
	closed    bool
	onPingReq func(connSeq int) (skipReply bool)
	onConnect func(connSeq int)
	wg        sync.WaitGroup
	stopOnce  sync.Once
}

func startMiniBroker(ln net.Listener) *miniBroker {
	b := &miniBroker{
		ln:    ln,
		conns: make(map[net.Conn]struct{}),
	}
	b.wg.Add(1)
	go b.acceptLoop()
	return b
}

func (b *miniBroker) Close() {
	b.stopOnce.Do(func() {
		b.mu.Lock()
		b.closed = true
		conns := make([]net.Conn, 0, len(b.conns))
		for c := range b.conns {
			conns = append(conns, c)
		}
		b.mu.Unlock()
		_ = b.ln.Close()
		for _, c := range conns {
			_ = c.Close()
		}
		b.wg.Wait()
	})
}

func (b *miniBroker) dropAllConns() {
	b.mu.Lock()
	conns := make([]net.Conn, 0, len(b.conns))
	for c := range b.conns {
		conns = append(conns, c)
	}
	b.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (b *miniBroker) acceptLoop() {
	defer b.wg.Done()
	for {
		c, err := b.ln.Accept()
		if err != nil {
			return
		}
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			_ = c.Close()
			return
		}
		b.accepts++
		seq := b.accepts
		b.conns[c] = struct{}{}
		b.mu.Unlock()

		b.wg.Add(1)
		go func(conn net.Conn, connSeq int) {
			defer b.wg.Done()
			defer func() {
				b.mu.Lock()
				delete(b.conns, conn)
				b.mu.Unlock()
				_ = conn.Close()
			}()
			b.serve(conn, connSeq)
		}(c, seq)
	}
}

func (b *miniBroker) serve(conn net.Conn, connSeq int) {
	first, err := packets.ReadPacket(conn)
	if err != nil {
		return
	}
	if _, ok := first.(*packets.ConnectPacket); !ok {
		return
	}
	b.mu.Lock()
	onConn := b.onConnect
	b.mu.Unlock()
	if onConn != nil {
		onConn(connSeq)
	}

	ca := packets.NewControlPacket(packets.Connack).(*packets.ConnackPacket)
	ca.ReturnCode = packets.Accepted
	if err := ca.Write(conn); err != nil {
		return
	}

	for {
		pkt, err := packets.ReadPacket(conn)
		if err != nil {
			return
		}
		switch m := pkt.(type) {
		case *packets.PingreqPacket:
			if b.onPingReq != nil && b.onPingReq(connSeq) {
				continue
			}
			resp := packets.NewControlPacket(packets.Pingresp).(*packets.PingrespPacket)
			if err := resp.Write(conn); err != nil {
				return
			}
		case *packets.SubscribePacket:
			sa := packets.NewControlPacket(packets.Suback).(*packets.SubackPacket)
			sa.MessageID = m.MessageID
			sa.ReturnCodes = append([]byte(nil), m.Qoss...)
			if err := sa.Write(conn); err != nil {
				return
			}
		case *packets.UnsubscribePacket:
			ua := packets.NewControlPacket(packets.Unsuback).(*packets.UnsubackPacket)
			ua.MessageID = m.MessageID
			if err := ua.Write(conn); err != nil {
				return
			}
		case *packets.PublishPacket:
			switch m.Qos {
			case 1:
				pa := packets.NewControlPacket(packets.Puback).(*packets.PubackPacket)
				pa.MessageID = m.MessageID
				if err := pa.Write(conn); err != nil {
					return
				}
			case 2:
				pr := packets.NewControlPacket(packets.Pubrec).(*packets.PubrecPacket)
				pr.MessageID = m.MessageID
				if err := pr.Write(conn); err != nil {
					return
				}
			}
		case *packets.PubrelPacket:
			pc := packets.NewControlPacket(packets.Pubcomp).(*packets.PubcompPacket)
			pc.MessageID = m.MessageID
			if err := pc.Write(conn); err != nil {
				return
			}
		case *packets.DisconnectPacket:
			return
		}
	}
}

func waitUntil(deadline time.Duration, pred func() bool) bool {
	end := time.Now().Add(deadline)
	for time.Now().Before(end) {
		if pred() {
			return true
		}
		time.Sleep(100 * time.Millisecond)
	}
	return pred()
}
