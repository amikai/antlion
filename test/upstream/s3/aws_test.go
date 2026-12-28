package s3_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// skipAWSBug takes the link of the upstream issue, or notReported.
func skipAWSBug(t *testing.T, issue, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in aws/aws-sdk-go-v2 feature/s3/transfermanager v0.6.10, " + issue + ": " + symptom)
	}
}

// runAWS calls f in a synctest bubble with a server and a transfer manager on a
// virtual network.
func runAWS(t *testing.T, f func(t *testing.T, srv *server, tm *transfermanager.Client)) {
	synctest.Test(t, func(t *testing.T) {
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
		f(t, srv, transfermanager.New(s3.New(s3.Options{
			BaseEndpoint: aws.String("http://" + serverAddr),
			Region:       "us-east-1",
			UsePathStyle: true,
			HTTPClient:   &http.Client{Transport: transport},
			Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
				return aws.Credentials{AccessKeyID: "user", SecretAccessKey: "password"}, nil
			}),
		})))
	})
}

// The documentation of GetObjectInput.IfMatch says: "Return the object only if
// its entity tag (ETag) is the same as the one specified in this header;
// otherwise, return a 412 Precondition Failed error."
//
// GetObject asks for the ETag with a HeadObject request that leaves IfMatch
// out, and then replaces the IfMatch of the caller by the ETag that it got. So
// the caller gets an object that it did not ask for, without an error.
// DownloadObject with the same input is the control.
func TestAWSGetObjectIgnoresIfMatch(t *testing.T) {
	skipAWSBug(t, "https://github.com/aws/aws-sdk-go-v2/issues/3729", "GetObject ignores IfMatch and returns an object with another ETag")
	runAWS(t, func(t *testing.T, srv *server, tm *transfermanager.Client) {
		srv.put("/bucket/o", content(1000, 1))
		stale := aws.String(etag(content(1000, 0)))

		_, err := tm.DownloadObject(t.Context(), &transfermanager.DownloadObjectInput{
			Bucket: aws.String(bucket), Key: aws.String("o"), IfMatch: stale, WriterAt: types.NewWriteAtBuffer(nil),
		})
		require.ErrorContains(t, err, "PreconditionFailed", "control: DownloadObject")

		out, err := tm.GetObject(t.Context(), &transfermanager.GetObjectInput{
			Bucket: aws.String(bucket), Key: aws.String("o"), IfMatch: stale,
		})
		if err == nil {
			_, err = io.ReadAll(out.Body)
		}
		assert.ErrorContains(t, err, "PreconditionFailed", "GetObject")
	})
}

// io.Reader says that Read "returns the number of bytes read (0 <= n <=
// len(p))" and that "callers should always process the n > 0 bytes returned
// before considering the error err".
//
// With GetObjectRanges, Read copies each range to its place in p in the order
// of arrival and returns the sum of the lengths. When a range fails and a later
// one has arrived, n counts the later one, but p starts with a hole.
func TestAWSGetObjectReadCountsBytesBehindHole(t *testing.T) {
	skipAWSBug(t, notReported, "Read of GetObject returns n > 0 for bytes that it did not write when a range fails")
	runAWS(t, func(t *testing.T, srv *server, tm *transfermanager.Client) {
		const partSize = 1000
		data := content(3*partSize, 1)
		srv.put("/bucket/o", data)
		srv.refuse = func(r *http.Request) bool {
			if r.Header.Get("Range") != "bytes=0-999" {
				return false
			}
			time.Sleep(time.Second) // the other ranges arrive first
			return true
		}
		out, err := tm.GetObject(t.Context(), &transfermanager.GetObjectInput{
			Bucket: aws.String(bucket), Key: aws.String("o"),
		}, func(o *transfermanager.Options) {
			o.GetObjectType = types.GetObjectRanges
			o.PartSizeBytes = partSize
		})
		require.NoError(t, err)
		p := make([]byte, len(data))
		n, err := io.ReadFull(out.Body, p)
		require.ErrorContains(t, err, "AccessDenied")
		assert.True(t, bytes.Equal(data[:n], p[:n]), "the %d bytes that Read returned differ from the object", n)
	})
}

// UploadObject reads up to MultipartUploadThreshold bytes, 16 MiB by default,
// to choose the kind of upload. For a larger body it puts what it does not need
// yet back by storing a new reader in the Body field of the caller's input. The
// documentation does not mention this. A program that rewinds its file and calls
// UploadObject with the same input again, for example to try once more, uploads
// something else: an empty object after a successful upload, and an object with
// extra data in front after a failed one. UploadObject returns no error.
func TestAWSUploadObjectReplacesBody(t *testing.T) {
	skipAWSBug(t, "https://github.com/aws/aws-sdk-go-v2/issues/3728", "a second UploadObject with the same input and a rewound body stores a wrong object and returns nil")
	for name, failFirst := range map[string]bool{"after a success": false, "after a failure": true} {
		t.Run(name, func(t *testing.T) {
			runAWS(t, func(t *testing.T, srv *server, tm *transfermanager.Client) {
				refuse := failFirst
				srv.refuse = func(*http.Request) bool { return refuse }
				data := content(17<<20, 0)
				body := bytes.NewReader(data)
				input := &transfermanager.UploadObjectInput{
					Bucket: aws.String(bucket), Key: aws.String("o"), Body: body,
				}
				_, err := tm.UploadObject(t.Context(), input)
				require.Equal(t, failFirst, err != nil, "first upload: %v", err)

				refuse = false
				_, err = body.Seek(0, io.SeekStart)
				require.NoError(t, err)
				_, err = tm.UploadObject(t.Context(), input)
				require.NoError(t, err)
				stored := srv.object("/bucket/o")
				assert.True(t, bytes.Equal(data, stored), "uploaded %d bytes, the object has %d", len(data), len(stored))
			})
		})
	}
}

// The documentation of UploadDirectoryFailurePolicy says: "If the
// OnUploadFailed returns non-nil error, uploader will cancel all ongoing single
// object upload requests and terminate the upload directory process".
//
// Nothing is cancelled. The other uploads go on to their end, however long that
// takes, and UploadDirectory returns only after them. DownloadDirectory has the
// same sentence and the same behaviour.
func TestAWSDirectoryFailureDoesNotCancel(t *testing.T) {
	skipAWSBug(t, "https://github.com/aws/aws-sdk-go-v2/issues/3730", "after a failure, UploadDirectory and DownloadDirectory wait for the other transfers instead of cancelling them")
	slowServer := func(srv *server) {
		srv.refuse = func(r *http.Request) bool {
			switch r.URL.Path {
			case "/bucket/bad":
				time.Sleep(time.Second) // the other transfer is ongoing
				return true
			case "/bucket/slow":
				select {
				case <-time.After(time.Hour):
				case <-r.Context().Done(): // the client cancelled it
				}
			}
			return false
		}
	}
	t.Run("upload", func(t *testing.T) {
		runAWS(t, func(t *testing.T, srv *server, tm *transfermanager.Client) {
			slowServer(srv)
			dir := t.TempDir()
			for _, name := range []string{"bad", "slow"} {
				require.NoError(t, os.WriteFile(filepath.Join(dir, name), content(100, 0), 0o600))
			}
			start := time.Now()
			_, err := tm.UploadDirectory(t.Context(), &transfermanager.UploadDirectoryInput{
				Bucket: aws.String(bucket), Source: aws.String(dir),
			})
			require.ErrorContains(t, err, "AccessDenied")
			assert.Less(t, time.Since(start), time.Minute, "time until UploadDirectory returned")
		})
	})
	t.Run("download", func(t *testing.T) {
		runAWS(t, func(t *testing.T, srv *server, tm *transfermanager.Client) {
			slowServer(srv)
			srv.put("/bucket/bad", content(100, 0))
			srv.put("/bucket/slow", content(100, 0))
			start := time.Now()
			_, err := tm.DownloadDirectory(t.Context(), &transfermanager.DownloadDirectoryInput{
				Bucket: aws.String(bucket), Destination: aws.String(t.TempDir()),
			})
			require.ErrorContains(t, err, "AccessDenied")
			assert.Less(t, time.Since(start), time.Minute, "time until DownloadDirectory returned")
		})
	})
}
