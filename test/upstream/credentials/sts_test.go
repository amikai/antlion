package credentials_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// notReported stands in for the link of a bug that has no upstream issue yet.
const notReported = "not reported yet"

// skipUpstreamBug takes the link of the upstream issue, or notReported.
func skipUpstreamBug(t *testing.T, issue, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in aws/aws-sdk-go-v2 v1.51.2, " + issue + ": " + symptom)
	}
}

const (
	serverAddr = "10.0.1.1:80"
	lifetime   = time.Hour
)

func assumeRoleReply(key int32) string {
	return fmt.Sprintf(`<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials>`+
		`<AccessKeyId>KEY%d</AccessKeyId><SecretAccessKey>secret</SecretAccessKey><SessionToken>token</SessionToken>`+
		`<Expiration>%s</Expiration></Credentials></AssumeRoleResult></AssumeRoleResponse>`,
		key, time.Now().Add(lifetime).UTC().Format(time.RFC3339))
}

// The announcement of the credential refresh (aws-sdk-go-v2 issue 3694) says:
// "When the SDK cannot refresh expiring credentials from one of the credential
// providers listed below, for example during a credential source outage, it now
// continues using cached credentials and retries the refresh with a backoff
// instead of immediately failing the request."
//
// That holds if STS answers with an error, which is the control here. If STS
// takes one request and never answers it, the refresh stays in flight: it has no
// time limit, and the deadline of the caller does not reach it. From a minute
// before the credentials expire, each call joins that refresh and fails, although
// the credentials are still valid and STS answers other requests again.
func TestAWSCredentialsStuckBehindOneSilentReply(t *testing.T) {
	skipUpstreamBug(t, notReported, "one STS request without an answer blocks the refresh of the credentials forever")
	for _, test := range []struct {
		name   string
		outage http.HandlerFunc
	}{
		{"control with an error", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) }},
		{"silence", func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				defer time.Sleep(time.Minute) // lets the stuck refresh fail once the network is closed
				vnet := wiretest.NewNet(1)
				defer vnet.Close()
				start := time.Now()
				var requests atomic.Int32
				srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					n := requests.Add(1)
					io.Copy(io.Discard, r.Body)
					// The outage is over ten minutes before the credentials expire.
					if since := time.Since(start); since > time.Minute && since < lifetime-10*time.Minute {
						test.outage(w, r)
						return
					}
					io.WriteString(w, assumeRoleReply(n))
				})}
				go srv.Serve(vnet.MustListen("tcp", serverAddr))
				defer srv.Close()
				transport := &http.Transport{DialContext: vnet.Dialer("10.0.0.1").DialContext}
				defer transport.CloseIdleConnections()

				client := sts.New(sts.Options{
					BaseEndpoint: aws.String("http://" + serverAddr),
					Region:       "us-east-1",
					HTTPClient:   &http.Client{Transport: transport},
					Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
						return aws.Credentials{AccessKeyID: "user", SecretAccessKey: "password"}, nil
					}),
				})
				cache := aws.NewCredentialsCache(stscreds.NewAssumeRoleProvider(client, "arn:aws:iam::123456789012:role/test"))
				retrieve := func() (aws.Credentials, error) {
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					return cache.Retrieve(ctx)
				}

				_, err := retrieve()
				require.NoError(t, err)
				time.Sleep(lifetime - 14*time.Minute - time.Since(start)) // in the advisory window, during the outage
				first, err := retrieve()
				require.NoError(t, err, "a refresh during the outage")
				require.Equal(t, "KEY1", first.AccessKeyID)

				time.Sleep(lifetime - 30*time.Second - time.Since(start)) // the first credentials are still valid
				_, err = retrieve()
				assert.NoError(t, err, "30 seconds before the credentials expire")

				time.Sleep(2*lifetime - time.Since(start)) // long after the outage
				last, err := retrieve()
				if assert.NoError(t, err, "over an hour after the outage") {
					assert.False(t, last.Expired(), "the credentials are expired")
				}
			})
		})
	}
}
