package s3_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// notReported stands in for the link of a bug that has no upstream issue yet.
const notReported = "not reported yet"

// skipUpstreamBug takes the link of the upstream issue, or notReported.
func skipUpstreamBug(t *testing.T, issue, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in minio/minio-go v7.4.1, " + issue + ": " + symptom)
	}
}

const (
	bucket     = "bucket"
	serverAddr = "10.0.1.1:9000"
)

// run calls f in a synctest bubble with a server and a client on a virtual
// network.
func run(t *testing.T, opts minio.Options, f func(t *testing.T, srv *server, client *minio.Client)) {
	synctest.Test(t, func(t *testing.T) { runRealTime(t, opts, f) })
}

// runRealTime is run without the bubble.
func runRealTime(t *testing.T, opts minio.Options, f func(t *testing.T, srv *server, client *minio.Client)) {
	vnet := wiretest.NewNet(1)
	defer vnet.Close()
	srv := newServer(vnet.MustListen("tcp", serverAddr))
	defer srv.http.Close()

	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return vnet.DialFromContext(ctx, network, "10.0.0.1:0", addr)
		},
		DisableCompression: true,
	}
	defer transport.CloseIdleConnections()
	opts.Creds = credentials.NewStaticV4("user", "password", "")
	opts.Region = "us-east-1"
	opts.Transport = transport
	client, err := minio.New(serverAddr, &opts)
	require.NoError(t, err)
	f(t, srv, client)
}

// content returns n bytes that differ from one position to the next, so that a
// shifted or mixed copy is noticed.
func content(n int, salt byte) []byte {
	data := make([]byte, n)
	for i := range data {
		data[i] = byte(i) ^ byte(i>>8) ^ byte(i>>16) ^ salt
	}
	return data
}

// The documentation of Options.MaxRetries says: "Number of times a request is
// retried. Defaults to 10 retries if this option is not configured."
//
// With TrailingHeaders, the parts of a file or another io.ReaderAt are sent
// once. The reader that computes the trailing checksum has no Seek method, and
// executeMethod does not retry a body that it cannot rewind. So one broken
// connection fails the whole upload. Without TrailingHeaders it is retried.
func TestMinioPartNotRetriedWithTrailingHeaders(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/minio/minio-go/issues/2411", "with TrailingHeaders, one broken connection fails a multipart upload without a retry")
	for name, trailing := range map[string]bool{"control": false, "trailing headers": true} {
		t.Run(name, func(t *testing.T) {
			run(t, minio.Options{TrailingHeaders: trailing}, func(t *testing.T, srv *server, client *minio.Client) {
				var attempts atomic.Int32
				srv.before = func(_ http.ResponseWriter, r *http.Request) {
					if r.URL.Query().Get("partNumber") == "2" && attempts.Add(1) == 1 {
						panic(http.ErrAbortHandler) // breaks the connection
					}
				}
				data := content(11<<20, 0)
				_, err := client.PutObject(t.Context(), bucket, "o", bytes.NewReader(data), int64(len(data)),
					minio.PutObjectOptions{PartSize: 5 << 20})
				assert.NoError(t, err)
				assert.EqualValues(t, 2, attempts.Load(), "attempts to send part 2")
				assert.True(t, bytes.Equal(data, srv.object("/bucket/o")), "object on the server")
			})
		})
	}
}

// The documentation of PutObject says: "Upon errors during upload multipart
// operation is entirely aborted."
//
// When the reply to CompleteMultipartUpload is lost, the request is sent again.
// The server has completed the upload and does not know it any more, so
// PutObject returns NoSuchUpload for an object that it did store.
func TestMinioCompleteReplyLost(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/minio/minio-go/issues/2412", "PutObject returns NoSuchUpload for a stored object when the reply to CompleteMultipartUpload is lost")
	run(t, minio.Options{}, func(t *testing.T, srv *server, client *minio.Client) {
		var completes atomic.Int32
		srv.after = func(r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Query().Has("uploadId") && completes.Add(1) == 1 {
				panic(http.ErrAbortHandler)
			}
		}
		data := content(11<<20, 0)
		_, err := client.PutObject(t.Context(), bucket, "o", bytes.NewReader(data), int64(len(data)),
			minio.PutObjectOptions{PartSize: 5 << 20})
		require.True(t, bytes.Equal(data, srv.object("/bucket/o")), "object on the server")
		assert.NoError(t, err)
	})
}

// Object.Read holds the mutex of the Object while it waits for the server, and
// Close takes the same mutex before it cancels the request. The documentation
// does not mention this. A program that calls Close to give up on a stuck
// download blocks as well, for as long as the server is silent.
//
// The test uses the real clock, because a goroutine that waits for a mutex
// stops the virtual one.
func TestMinioObjectCloseBlocksBehindRead(t *testing.T) {
	skipUpstreamBug(t, notReported, "Object.Close blocks while a Read waits for a silent server")
	runRealTime(t, minio.Options{}, func(t *testing.T, srv *server, client *minio.Client) {
		silent := make(chan struct{})
		srv.before = func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "100")
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			w.Write(content(10, 0))
			w.(http.Flusher).Flush()
			<-silent
			panic(http.ErrAbortHandler)
		}
		obj, err := client.GetObject(t.Context(), bucket, "o", minio.GetObjectOptions{})
		require.NoError(t, err)
		readDone := make(chan struct{})
		go func() {
			defer close(readDone)
			io.Copy(io.Discard, obj)
		}()
		time.Sleep(200 * time.Millisecond)

		closed := make(chan struct{})
		go func() {
			defer close(closed)
			obj.Close()
		}()
		select {
		case <-closed:
		case <-time.After(3 * time.Second):
			t.Error("Close is still blocked after 3 seconds")
		}
		close(silent)
		<-readDone
		<-closed
	})
}

// FGetObject writes to a part file whose name depends only on the target and
// the ETag, and appends to it when it exists. Two calls for the same object and
// target append to the same file, and the documentation does not forbid that.
// Here the second call resumes the file of the first one, renames it and returns
// nil. The first one goes on writing to the end of the finished file.
func TestMinioConcurrentFGetObjectCorruptsFile(t *testing.T) {
	skipUpstreamBug(t, "https://github.com/minio/minio-go/issues/2413", "two FGetObject calls for one file return nil and leave a corrupt file")
	run(t, minio.Options{}, func(t *testing.T, srv *server, client *minio.Client) {
		data := content(1<<20, 0)
		srv.put("/bucket/o", data)
		// The first download gets half of the object, then waits until the
		// second one had the time to finish.
		var gets atomic.Int32
		srv.before = func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || gets.Add(1) > 1 {
				return
			}
			w.Header().Set("ETag", etag(data))
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			w.Header().Set("Content-Length", "1048576")
			w.Write(data[:len(data)/2])
			w.(http.Flusher).Flush()
			time.Sleep(10 * time.Second)
			w.Write(data[len(data)/2:])
			panic(http.ErrAbortHandler)
		}
		path := filepath.Join(t.TempDir(), "file")
		first := make(chan error, 1)
		go func() {
			first <- client.FGetObject(t.Context(), bucket, "o", path, minio.GetObjectOptions{})
		}()
		time.Sleep(time.Second)
		secondErr := client.FGetObject(t.Context(), bucket, "o", path, minio.GetObjectOptions{})
		firstErr := <-first
		require.False(t, firstErr != nil && secondErr != nil, "both calls failed: %v, %v", firstErr, secondErr)
		got, err := os.ReadFile(path)
		require.NoError(t, err)
		assert.True(t, bytes.Equal(data, got), "a call returned nil, but the file has %d bytes instead of %d", len(got), len(data))
	})
}

// FGetObject resumes a part file that a killed process left behind. It chooses
// the file by the ETag from StatObject, but the GET request does not name that
// ETag. If the object is replaced between the two requests, FGetObject returns
// nil for a file that starts with the old object and ends with the new one.
func TestMinioResumedFGetObjectMixesVersions(t *testing.T) {
	skipUpstreamBug(t, notReported, "a resumed FGetObject returns nil for a file made of two versions of the object")
	for name, replaced := range map[string]bool{"control": false, "replaced": true} {
		t.Run(name, func(t *testing.T) {
			run(t, minio.Options{}, func(t *testing.T, srv *server, client *minio.Client) {
				before, after := content(1<<20, 0), content(1<<20, 0xff)
				srv.put("/bucket/o", before)
				dir := t.TempDir()
				path := filepath.Join(dir, "file")

				// Find out the name of the part file, then leave half of it.
				var part string
				srv.before = func(_ http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodGet {
						files, _ := filepath.Glob(filepath.Join(dir, "*.part.minio"))
						part = files[0]
						panic(http.ErrAbortHandler)
					}
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				require.Error(t, client.FGetObject(ctx, bucket, "o", path, minio.GetObjectOptions{}))
				require.NoError(t, os.WriteFile(part, before[:len(before)/2], 0o600))

				srv.before = func(_ http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodGet && replaced {
						srv.put("/bucket/o", after)
					}
				}
				err := client.FGetObject(t.Context(), bucket, "o", path, minio.GetObjectOptions{})
				if !replaced {
					require.NoError(t, err)
				}
				if err != nil {
					return // an error is a fair answer
				}
				got, err := os.ReadFile(path)
				require.NoError(t, err)
				assert.True(t, bytes.Equal(before, got) || bytes.Equal(after, got), "the file is neither the old nor the new object")
			})
		})
	}
}
