package eventstream_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime/types"
	"github.com/aws/smithy-go/eventstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// notReported stands in for the link of a bug that has no upstream issue yet.
const notReported = "not reported yet"

// The tests in this file use the real clock. The goroutines that these bugs leave
// behind would never let a synctest bubble end.

func skipBidirectionalBug(t *testing.T, issue, symptom string) {
	t.Helper()
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in aws/aws-sdk-go-v2 service/bedrockruntime v1.66.3, " + issue + ": " + symptom)
	}
}

// bidirectionalClient returns a client whose requests reach handler over HTTP/2
// on a virtual network. The returned function closes everything.
func bidirectionalClient(handler http.HandlerFunc, credentials aws.CredentialsProviderFunc) (*bedrockruntime.Client, func()) {
	http2 := new(http.Protocols)
	http2.SetUnencryptedHTTP2(true)
	vnet := wiretest.NewNet(1)
	srv := &http.Server{Handler: handler, Protocols: http2}
	go srv.Serve(vnet.MustListen("tcp", serverAddr))
	transport := &http.Transport{Protocols: http2, DialContext: vnet.NewHost("10.0.0.1").DialContext}
	client := bedrockruntime.New(bedrockruntime.Options{
		BaseEndpoint: aws.String("http://" + serverAddr),
		Region:       "us-east-1",
		HTTPClient:   &http.Client{Transport: transport},
		Credentials:  credentials,
	})
	return client, func() {
		transport.CloseIdleConnections()
		srv.Close()
		vnet.Close()
	}
}

func staticCredentials(context.Context) (aws.Credentials, error) {
	return aws.Credentials{AccessKeyID: "user", SecretAccessKey: "password"}, nil
}

func inputChunk(text string) types.InvokeModelWithBidirectionalStreamInput {
	return &types.InvokeModelWithBidirectionalStreamInputMemberChunk{
		Value: types.BidirectionalInputPayloadPart{Bytes: []byte(text)},
	}
}

// answerChunks answers each input event with one output event, until the client
// ends its side with an empty message.
func answerChunks(t *testing.T, w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/vnd.amazon.eventstream")
	w.WriteHeader(http.StatusOK)
	w.(http.Flusher).Flush()
	for {
		msg, err := eventstream.NewDecoder().Decode(r.Body, nil)
		if err != nil || len(msg.Payload) == 0 {
			return
		}
		writeEvent(t, w, "chunk", `{"bytes":"YQ=="}`)
		w.(http.Flusher).Flush()
	}
}

// The call runs its middleware in a goroutine and waits for a first result. If
// something fails before the request is sent, the error is only recorded for
// tracing, and nobody sends that result. The call then waits forever. Its
// context does not help, because the call does not look at it.
//
// The documentation does not mention this. Each other operation of the client
// returns the error, as the control with InvokeModel shows. An application hits
// it when its credentials cannot be fetched, or with an invalid input.
func TestAWSBidirectionalStreamHangsWithoutCredentials(t *testing.T) {
	skipBidirectionalBug(t, "https://github.com/aws/aws-sdk-go-v2/issues/3734", "InvokeModelWithBidirectionalStream never returns if the credentials cannot be retrieved")
	errNoCredentials := errors.New("no credentials")
	client, closeAll := bidirectionalClient(http.NotFound, func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{}, errNoCredentials
	})
	defer closeAll()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	_, err := client.InvokeModel(ctx, &bedrockruntime.InvokeModelInput{ModelId: aws.String("model"), Body: []byte("{}")})
	require.ErrorIs(t, err, errNoCredentials, "control: an ordinary operation")

	result := make(chan error, 1)
	go func() {
		_, err := client.InvokeModelWithBidirectionalStream(ctx, &bedrockruntime.InvokeModelWithBidirectionalStreamInput{ModelId: aws.String("model")})
		result <- err
	}()
	select {
	case err := <-result:
		assert.ErrorIs(t, err, errNoCredentials)
	case <-time.After(5 * time.Second):
		assert.Fail(t, "the call has not returned 4 seconds after its context ended")
	}
}

// The client retries when the server answers the first attempt with 503. Each
// attempt gets a new pipe for the input events, but the stream that the caller
// got keeps the writer of the first attempt, and that pipe is closed. The second
// attempt is accepted, yet no event reaches it: Send fails, and the caller sees
// "read/write on closed pipe" instead of a working stream.
//
// The documentation of Send says: "Send writes the event to the stream blocking
// until the event is written."
func TestAWSBidirectionalStreamBreaksAfterRetry(t *testing.T) {
	skipBidirectionalBug(t, "https://github.com/aws/aws-sdk-go-v2/issues/3735", "after a retry, Send of a bidirectional stream writes to the closed pipe of the first attempt")
	for _, test := range []struct {
		name     string
		failures int32
	}{{"control without a retry", 0}, {"first attempt gets 503", 1}} {
		t.Run(test.name, func(t *testing.T) {
			var requests atomic.Int32
			client, closeAll := bidirectionalClient(func(w http.ResponseWriter, r *http.Request) {
				if requests.Add(1) <= test.failures {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				answerChunks(t, w, r)
			}, staticCredentials)
			defer closeAll()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			out, err := client.InvokeModelWithBidirectionalStream(ctx, &bedrockruntime.InvokeModelWithBidirectionalStreamInput{ModelId: aws.String("model")})
			require.NoError(t, err)
			stream := out.GetStream()
			require.Eventually(t, func() bool { return requests.Load() == test.failures+1 }, 20*time.Second, 10*time.Millisecond, "the server accepts an attempt")

			if assert.NoError(t, stream.Send(ctx, inputChunk("hello")), "Send on the accepted stream") {
				_, open := <-stream.Events()
				assert.True(t, open, "an answer to the event")
			}
			assert.NoError(t, stream.Close())
		})
	}
}

// The documentation of Close says: "Close must be called when done using the
// stream API. Not calling Close may result in resource leaks."
//
// A goroutine of each stream waits for the result of another attempt, on a
// channel that is never closed. It stays with its pipe after Close, also when
// nothing went wrong, so a process that opens streams all day only grows.
func TestAWSBidirectionalStreamLeaksGoroutine(t *testing.T) {
	skipBidirectionalBug(t, notReported, "each bidirectional stream leaves a goroutine behind after Close")
	client, closeAll := bidirectionalClient(func(w http.ResponseWriter, r *http.Request) {
		answerChunks(t, w, r)
	}, staticCredentials)
	defer closeAll()

	// Goroutines of other tests in this package may still be there.
	before := goroutinesIn("bedrockruntime.")
	const streams = 10
	for range streams {
		out, err := client.InvokeModelWithBidirectionalStream(t.Context(), &bedrockruntime.InvokeModelWithBidirectionalStreamInput{ModelId: aws.String("model")})
		require.NoError(t, err)
		stream := out.GetStream()
		require.NoError(t, stream.Send(t.Context(), inputChunk("hello")))
		require.NoError(t, stream.Writer.Close())
		for range stream.Events() {
		}
		require.NoError(t, stream.Close())
	}
	left := func() int { return goroutinesIn("bedrockruntime.") - before }
	assert.Eventually(t, func() bool { return left() <= 0 }, 5*time.Second, 50*time.Millisecond, "goroutines of closed streams")
	assert.LessOrEqual(t, left(), 0, "goroutines left by %d closed streams", streams)
}

// goroutinesIn counts the goroutines that run a function of pkg.
func goroutinesIn(pkg string) int {
	stacks := make([]byte, 1<<20)
	stacks = stacks[:runtime.Stack(stacks, true)]
	n := 0
	for stack := range strings.SplitSeq(string(stacks), "\n\n") {
		if strings.Contains(stack, pkg) {
			n++
		}
	}
	return n
}
