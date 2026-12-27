package eventstream_test

import (
	"context"
	"net"
	"net/http"
	"os"
	"testing"
	"testing/synctest"

	"github.com/amikai/testkit/wiretest"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime/types"
	"github.com/aws/smithy-go/eventstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// notReported stands in for the link of a bug that has no upstream issue yet.
const notReported = "not reported yet"

// skipUpstreamBug takes the link of the upstream issue, or notReported.
func skipUpstreamBug(t *testing.T, issue, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in aws/smithy-go v1.32.0, " + issue + ": " + symptom)
	}
}

const serverAddr = "10.0.1.1:80"

func writeEvent(t *testing.T, w http.ResponseWriter, name, payload string) {
	msg := eventstream.Message{Payload: []byte(payload)}
	msg.Headers.Set(eventstream.MessageTypeHeader, eventstream.StringValue(eventstream.EventMessageType))
	msg.Headers.Set(eventstream.EventTypeHeader, eventstream.StringValue(name))
	msg.Headers.Set(eventstream.ContentTypeHeader, eventstream.StringValue("application/json"))
	assert.NoError(t, eventstream.NewEncoder().Encode(w, msg))
}

// The documentation of ConverseStreamEventStream.Err says: "Err returns any
// error that occurred while reading or writing EventStream Events from the
// service API's response. Returns nil if there were no errors."
//
// When the connection breaks, net/http reports io.ErrUnexpectedEOF for a body
// that did not come to its end. The codec takes that for the regular end of the
// stream, so Events is closed and Err returns nil. A half answer of a model
// looks like a whole one. The same code reads the event streams of each other
// service, for example SubscribeToShard of Kinesis.
func TestAWSEventStreamHidesBrokenConnection(t *testing.T) {
	skipUpstreamBug(t, notReported, "an event stream that is cut by a broken connection ends without an error")
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/vnd.amazon.eventstream")
			writeEvent(t, w, "messageStart", `{"role":"assistant"}`)
			writeEvent(t, w, "contentBlockDelta", `{"contentBlockIndex":0,"delta":{"text":"Do not "}}`)
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler) // breaks the connection
		})}
		go srv.Serve(vnet.MustListen("tcp", serverAddr))
		defer srv.Close()

		transport := &http.Transport{
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				return vnet.DialFromContext(ctx, network, "10.0.0.1:0", addr)
			},
		}
		defer transport.CloseIdleConnections()
		client := bedrockruntime.New(bedrockruntime.Options{
			BaseEndpoint: aws.String("http://" + serverAddr),
			Region:       "us-east-1",
			HTTPClient:   &http.Client{Transport: transport},
			Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
				return aws.Credentials{AccessKeyID: "user", SecretAccessKey: "password"}, nil
			}),
		})
		out, err := client.ConverseStream(t.Context(), &bedrockruntime.ConverseStreamInput{
			ModelId: aws.String("model"),
			Messages: []types.Message{{
				Role:    types.ConversationRoleUser,
				Content: []types.ContentBlock{&types.ContentBlockMemberText{Value: "May I delete it?"}},
			}},
		})
		require.NoError(t, err)
		stream := out.GetStream()
		defer stream.Close()
		events := 0
		for range stream.Events() {
			events++
		}
		require.Equal(t, 2, events, "events before the connection broke")
		assert.Error(t, stream.Err(), "Err after a stream without its last events")
	})
}
