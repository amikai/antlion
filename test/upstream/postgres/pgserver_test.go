package postgres_test

import (
	"net"
	"sync"

	"github.com/jackc/pgx/v5/pgproto3"
)

type pgFakeServer struct {
	ln        net.Listener
	mu        sync.Mutex
	conns     []net.Conn
	wg        sync.WaitGroup
	onMessage func(c net.Conn, be *pgproto3.Backend, msg pgproto3.FrontendMessage, txStatus *byte) bool
}

func newPGFakeServer(ln net.Listener) *pgFakeServer {
	return &pgFakeServer{ln: ln}
}

func (s *pgFakeServer) start() {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			c, err := s.ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns = append(s.conns, c)
			s.mu.Unlock()
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				s.serve(c)
			}()
		}
	}()
}

func (s *pgFakeServer) Close() error {
	err := s.ln.Close()
	s.mu.Lock()
	conns := append([]net.Conn(nil), s.conns...)
	s.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	s.wg.Wait()
	return err
}

func (s *pgFakeServer) serve(c net.Conn) {
	defer c.Close()
	be := pgproto3.NewBackend(c, c)
	for {
		msg, err := be.ReceiveStartupMessage()
		if err != nil {
			return
		}
		switch msg.(type) {
		case *pgproto3.SSLRequest:
			if _, err := c.Write([]byte{'N'}); err != nil {
				return
			}
		case *pgproto3.CancelRequest:
			return
		case *pgproto3.StartupMessage:
			goto ready
		default:
			return
		}
	}

ready:
	be.Send(&pgproto3.AuthenticationOk{})
	be.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
	be.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
	be.Send(&pgproto3.ParameterStatus{Name: "server_version", Value: "17.0"})
	be.Send(&pgproto3.BackendKeyData{ProcessID: 42, SecretKey: []byte{1, 2, 3, 4}})
	be.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if err := be.Flush(); err != nil {
		return
	}

	txStatus := byte('I')
	for {
		msg, err := be.Receive()
		if err != nil {
			return
		}
		if s.onMessage != nil {
			if !s.onMessage(c, be, msg, &txStatus) {
				return
			}
		}
	}
}
