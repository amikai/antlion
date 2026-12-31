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

func TestAWSSTSCredentialsSurviveOutage(t *testing.T) {
	const (
		serverAddr   = "10.0.1.1:80"
		credLifetime = time.Hour
	)

	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		start := time.Now()
		var requests, outageResponses atomic.Int32
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := requests.Add(1)
			_, _ = io.Copy(io.Discard, r.Body)
			if since := time.Since(start); since > time.Minute && since < credLifetime-10*time.Minute {
				outageResponses.Add(1)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			_, _ = io.WriteString(w, stsAssumeRoleReply(n, time.Now().Add(credLifetime)))
		})}
		ln := vnet.MustListen("tcp", serverAddr)
		serveDone := make(chan struct{})
		go func() {
			defer close(serveDone)
			_ = srv.Serve(ln)
		}()
		defer func() {
			_ = srv.Close()
			<-serveDone
		}()

		transport := &http.Transport{DialContext: vnet.NewHost("10.0.0.1").DialContext}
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

		initial, err := retrieve()
		require.NoError(t, err)
		require.Equal(t, "KEY1", initial.AccessKeyID)

		time.Sleep(credLifetime - 14*time.Minute - time.Since(start))
		duringOutage, err := retrieve()
		require.NoError(t, err)
		require.Equal(t, "KEY1", duringOutage.AccessKeyID)
		require.GreaterOrEqual(t, outageResponses.Load(), int32(1))

		time.Sleep(credLifetime - 30*time.Second - time.Since(start))
		recovered, err := retrieve()
		require.NoError(t, err)
		assert.NotEmpty(t, recovered.AccessKeyID)
		assert.False(t, recovered.Expired())

		time.Sleep(2*credLifetime - time.Since(start))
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

func stsAssumeRoleReply(key int32, expiration time.Time) string {
	return fmt.Sprintf(`<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials>`+
		`<AccessKeyId>KEY%d</AccessKeyId><SecretAccessKey>secret</SecretAccessKey><SessionToken>token</SessionToken>`+
		`<Expiration>%s</Expiration></Credentials></AssumeRoleResult></AssumeRoleResponse>`,
		key, expiration.UTC().Format(time.RFC3339))
}
