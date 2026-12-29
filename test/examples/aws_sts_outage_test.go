package examples_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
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

const (
	stsServerAddr   = "10.0.1.1:80"
	stsCredLifetime = time.Hour
)

func stsAssumeRoleReply(key int32) string {
	return fmt.Sprintf(`<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials>`+
		`<AccessKeyId>KEY%d</AccessKeyId><SecretAccessKey>secret</SecretAccessKey><SessionToken>token</SessionToken>`+
		`<Expiration>%s</Expiration></Credentials></AssumeRoleResult></AssumeRoleResponse>`,
		key, time.Now().Add(stsCredLifetime).UTC().Format(time.RFC3339))
}

func TestAWSSTSCredentialsSurviveOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		start := time.Now()
		var requests atomic.Int32
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := requests.Add(1)
			_, _ = io.Copy(io.Discard, r.Body)
			if since := time.Since(start); since > time.Minute && since < stsCredLifetime-10*time.Minute {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			_, _ = io.WriteString(w, stsAssumeRoleReply(n))
		})}
		ln := vnet.MustListen("tcp", stsServerAddr)
		serveDone := make(chan struct{})
		go func() {
			defer close(serveDone)
			_ = srv.Serve(ln)
		}()
		defer func() {
			_ = srv.Close()
			<-serveDone
		}()

		transport := &http.Transport{DialContext: vnet.Dialer("10.0.0.1").DialContext}
		client := sts.New(sts.Options{
			BaseEndpoint: aws.String("http://" + stsServerAddr),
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

		initial, err := retrieve()
		require.NoError(t, err)
		require.Equal(t, "KEY1", initial.AccessKeyID)

		time.Sleep(stsCredLifetime - 14*time.Minute - time.Since(start))
		duringOutage, err := retrieve()
		require.NoError(t, err)
		require.Equal(t, "KEY1", duringOutage.AccessKeyID)

		time.Sleep(stsCredLifetime - 30*time.Second - time.Since(start))
		_, err = retrieve()
		require.NoError(t, err)

		time.Sleep(2*stsCredLifetime - time.Since(start))
		refreshed, err := retrieve()
		require.NoError(t, err)
		assert.False(t, refreshed.Expired())
		assert.NotEqual(t, "KEY1", refreshed.AccessKeyID)

		assert.GreaterOrEqual(t, vnet.ActiveConnections(), 1)
		transport.CloseIdleConnections()
		synctest.Wait()
		assert.Zero(t, vnet.ActiveConnections())
	})
}
