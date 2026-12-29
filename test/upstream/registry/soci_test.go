package registry_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/awslabs/soci-snapshotter/config"
	"github.com/awslabs/soci-snapshotter/fs/remote"
	"github.com/awslabs/soci-snapshotter/service/resolver"
	"github.com/containerd/containerd/v2/pkg/reference"
	rhttp "github.com/hashicorp/go-retryablehttp"
	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func skipUpstreamBug(t *testing.T, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in awslabs/soci-snapshotter v0.16.1, https://github.com/awslabs/soci-snapshotter/issues/2164: " + symptom)
	}
}

const (
	registryAddr = "10.0.1.1:80"
	layerSize    = 1 << 20
	offset       = 5000
	readSize     = 100_000
)

// readLayer resolves a layer of a registry that redirects blobs to a storage
// server, as ECR does to S3, and then reads a part of the layer once, as the lazy
// loading of a file does. storage may answer a request of that read, and reports
// whether it did.
func readLayer(t *testing.T, storage func(w http.ResponseWriter, body []byte) bool) (err error) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		defer vnet.Close()

		layer := make([]byte, layerSize)
		rand.NewChaCha8([32]byte{}).Read(layer)
		reading := false
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, "/v2/") {
				http.Redirect(w, r, "http://"+registryAddr+"/storage", http.StatusTemporaryRedirect)
				return
			}
			if reading && storage(w, layer[offset:offset+readSize]) {
				return
			}
			http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(layer))
		})}
		go srv.Serve(vnet.MustListen("tcp", registryAddr))
		defer srv.Close()

		ref, parseErr := reference.Parse(registryAddr + "/repo:latest")
		require.NoError(t, parseErr)
		cfg := config.NewConfig().FSConfig // the defaults, with 8 retries
		hosts, hostsErr := resolver.NewRegistryManager(t.Context(), cfg.RetryableHTTPClientConfig, config.ResolverConfig{}, nil).AsRegistryHosts()(ref)
		require.NoError(t, hostsErr)
		hosts[0].Scheme = "http"
		transport := hosts[0].Client.Transport.(interface{ Client() *rhttp.Client }).Client().HTTPClient.Transport.(*http.Transport)
		transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			return vnet.DialContext(ctx, network, addr)
		}
		defer transport.CloseIdleConnections()

		blob, resolveErr := remote.NewResolver(cfg.BlobConfig, nil).Resolve(t.Context(), hosts, ref,
			ocispec.Descriptor{Digest: digest.FromBytes(layer), Size: layerSize})
		require.NoError(t, resolveErr)

		reading = true
		p := make([]byte, readSize)
		if _, err = blob.ReadAt(p, offset); err == nil {
			assert.True(t, bytes.Equal(layer[offset:offset+readSize], p), "wrong data")
		}
	})
	return err
}

// fetchSpanWithRetries in fs/span-manager does not retry a failed fetch, "because
// retries already happen lower in the stack in httpFetcher. If there is an error
// fetching data from remote, it is not an transient error."
//
// That holds only until the response headers arrive, which is the control here. A
// connection that breaks in the body of the reply is not retried anywhere. The
// error goes up to the FUSE handler, so a process in the container gets an
// input/output error from a file read because of one broken connection, and the
// background fetcher gives up on the layer.
func TestSOCIBrokenBodyIsNotRetried(t *testing.T) {
	skipUpstreamBug(t, "a lazy read fails when one connection breaks in the body of the reply")
	for _, test := range []struct {
		name string
		sent int // bytes of the body before the connection breaks, or -1 to break before the headers
	}{
		{"control before the headers", -1},
		{"halfway through the body", readSize / 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			broken := false
			err := readLayer(t, func(w http.ResponseWriter, body []byte) bool {
				if broken {
					return false
				}
				broken = true
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					panic(err)
				}
				defer conn.Close()
				if test.sent >= 0 {
					fmt.Fprintf(conn, "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes %d-%d/%d\r\nContent-Length: %d\r\n\r\n",
						offset, offset+readSize-1, layerSize, readSize)
					conn.Write(body[:test.sent])
				}
				return true
			})
			assert.NoError(t, err)
		})
	}
}
