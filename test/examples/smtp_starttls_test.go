package examples_test

import (
	"context"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/amikai/antlion/smtptest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	gomail "github.com/wneessen/go-mail"
)

func TestSMTPConcurrentSTARTTLS(t *testing.T) {
	const (
		user    = "alice"
		pass    = "s3cret"
		sender  = "sender@example.com"
		rcpt    = "rcpt@example.com"
		body    = "hello\r\n.leading dot\r\n"
		workers = 4
	)

	srv := smtptest.NewSTARTTLSServer(t)
	srv.SetUser(user, pass)

	host, p, err := net.SplitHostPort(srv.Addr)
	require.NoError(t, err)
	port, err := strconv.Atoi(p)
	require.NoError(t, err)

	client, err := gomail.NewClient(host,
		gomail.WithPort(port),
		gomail.WithUsername(user),
		gomail.WithPassword(pass),
		gomail.WithTLSPolicy(gomail.TLSMandatory),
		gomail.WithTLSConfig(srv.ClientTLSConfig()),
		gomail.WithOpportunisticSMTPAuth(gomail.SMTPAuthSCRAMSHA256),
	)
	require.NoError(t, err)

	msgs := make([]*gomail.Msg, workers)
	for i := range workers {
		msgs[i] = smtpNewGoMailMsg(t, sender, rcpt, body)
	}

	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			errs[i] = client.DialAndSend(msgs[i])
		})
	}
	wg.Wait()

	for _, sendErr := range errs {
		require.NoError(t, sendErr)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	received, err := srv.Wait(ctx, workers)
	require.NoError(t, err)
	require.Len(t, received, workers)
	for _, msg := range received {
		assert.Equal(t, sender, msg.From)
		assert.Equal(t, []string{rcpt}, msg.To)
		assert.Contains(t, string(msg.Data), "\r\n.leading dot\r\n")
	}
}

func smtpNewGoMailMsg(t *testing.T, from, to, body string) *gomail.Msg {
	t.Helper()
	m := gomail.NewMsg()
	require.NoError(t, m.From(from))
	require.NoError(t, m.To(to))
	m.Subject("from go-mail")
	m.SetDateWithValue(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	m.SetMessageIDWithValue("go-mail@example.com")
	m.SetBodyString(gomail.TypeTextPlain, body)
	return m
}
