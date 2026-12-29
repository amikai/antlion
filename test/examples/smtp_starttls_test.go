package examples_test

import (
	"context"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/amikai/testkit/smtptest"
	"github.com/stretchr/testify/require"
	gomail "github.com/wneessen/go-mail"
)

const (
	smtpUser   = "alice"
	smtpPass   = "s3cret"
	smtpSender = "sender@example.com"
	smtpRcpt   = "rcpt@example.com"
	smtpBody   = "hello\r\n.leading dot\r\n"
)

var smtpFixedDate = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func smtpNewGoMailMsg(t *testing.T, to ...string) *gomail.Msg {
	t.Helper()
	m := gomail.NewMsg()
	require.NoError(t, m.From(smtpSender))
	require.NoError(t, m.To(to...))
	m.Subject("from go-mail")
	m.SetDateWithValue(smtpFixedDate)
	m.SetMessageIDWithValue("go-mail@example.com")
	m.SetBodyString(gomail.TypeTextPlain, smtpBody)
	return m
}

func TestSMTPConcurrentSTARTTLS(t *testing.T) {
	srv := smtptest.NewSTARTTLSServer(t)
	srv.SetUser(smtpUser, smtpPass)

	host, p, err := net.SplitHostPort(srv.Addr)
	require.NoError(t, err)
	port, err := strconv.Atoi(p)
	require.NoError(t, err)

	client, err := gomail.NewClient(host,
		gomail.WithPort(port),
		gomail.WithUsername(smtpUser),
		gomail.WithPassword(smtpPass),
		gomail.WithTLSPolicy(gomail.TLSMandatory),
		gomail.WithTLSConfig(srv.ClientTLSConfig()),
		gomail.WithOpportunisticSMTPAuth(gomail.SMTPAuthSCRAMSHA256),
	)
	require.NoError(t, err)

	const workers = 4
	msgs := make([]*gomail.Msg, workers)
	for i := range workers {
		msgs[i] = smtpNewGoMailMsg(t, smtpRcpt)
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
}
