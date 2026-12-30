package seaweedfs_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/topology"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func skipUpstreamBug(t *testing.T, symptom string) {
	t.Helper()
	if os.Getenv("TESTKIT_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in seaweedfs/seaweedfs 67b510d, https://github.com/seaweedfs/seaweedfs/issues/14992: " + symptom)
	}
}

const (
	volumeID = needle.VolumeId(1)
	fileID   = "/1,01637037d6"
)

var volumeHosts = []string{"127.0.0.1", "127.0.0.2"}

func hostAddr(host string) net.Addr { return &net.IPAddr{IP: net.ParseIP(host)} }

// master tells the volume servers where the replicas are.
type master struct {
	master_pb.UnimplementedSeaweedServer
}

func (master) LookupVolume(_ context.Context, req *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error) {
	resp := &master_pb.LookupVolumeResponse{}
	for _, id := range req.VolumeOrFileIds {
		found := &master_pb.LookupVolumeResponse_VolumeIdLocation{VolumeOrFileId: id}
		for _, host := range volumeHosts {
			found.Locations = append(found.Locations, &master_pb.Location{Url: host + ":8080"})
		}
		resp.VolumeIdLocations = append(resp.VolumeIdLocations, found)
	}
	return resp, nil
}

// cluster is two volume servers with one volume of replication 001, on a virtual
// network. The volumes, the write path and its replication are those of seaweedfs.
type cluster struct {
	t      *testing.T
	vnet   *wiretest.Net
	client *http.Client
}

func newCluster(t *testing.T) *cluster {
	vnet := wiretest.NewNet(1)
	t.Cleanup(func() { vnet.Close() })

	// Only the lookup of the replicas goes over the real loopback.
	masterListener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	masterServer := grpc.NewServer()
	master_pb.RegisterSeaweedServer(masterServer, master{})
	go masterServer.Serve(masterListener)
	t.Cleanup(masterServer.Stop)
	masterPort := masterListener.Addr().(*net.TCPAddr).Port
	masterAddr := pb.NewServerAddressWithGrpcPort(masterListener.Addr().String(), masterPort)

	for i, host := range volumeHosts {
		store := storage.NewStore(nil, host, 8080, 18080, "", "", []string{t.TempDir()}, []int32{8}, []util.MinFreeSpace{{}}, "",
			storage.NeedleMapInMemory, []types.DiskType{types.HardDriveType}, nil, 0, stats.DiskIOProbeConfig{})
		t.Cleanup(store.Close)
		require.NoError(t, store.AddVolume(volumeID, "", storage.NeedleMapInMemory, "001", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))

		srv := &http.Server{Handler: volumeHandler(store, masterAddr)}
		go srv.Serve(vnet.MustListen("tcp", host+":8080"))
		t.Cleanup(func() { srv.Close() })

		// seaweedfs has no option for the dialer of its replication, but it dials
		// addresses of its own process through memory. That leads to the virtual
		// network here; only the other volume server dials this one.
		peer := volumeHosts[1-i]
		inProcess := util.NewInProcessListener(host+":8080", 0, nil)
		t.Cleanup(func() { inProcess.Close() })
		go func() {
			for {
				from, err := inProcess.Accept()
				if err != nil {
					return
				}
				go func() {
					defer from.Close()
					to, err := vnet.DialFromContext(context.Background(), "tcp", peer+":0", host+":8080")
					if err != nil {
						return
					}
					defer to.Close()
					go func() {
						defer from.Close()
						io.Copy(from, to)
					}()
					io.Copy(to, from)
				}()
			}
		}()
	}
	transport := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		return vnet.DialFromContext(ctx, network, "127.0.0.3:0", addr) // the clients have a host of their own
	}}
	t.Cleanup(transport.CloseIdleConnections)
	return &cluster{t: t, vnet: vnet, client: &http.Client{Transport: transport, Timeout: 30 * time.Second}}
}

// volumeHandler does what PostHandler and GetOrHeadHandler of weed/server do.
func volumeHandler(store *storage.Store, masterAddr pb.ServerAddress) http.HandlerFunc {
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	masterFn := func(context.Context) pb.ServerAddress { return masterAddr }
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			n := new(needle.Needle)
			if err := n.ParsePath(fileID[len("/1,"):]); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if _, err := store.ReadVolumeNeedle(volumeID, n, nil, nil); err != nil {
				http.Error(w, err.Error(), http.StatusNotFound)
				return
			}
			w.Write(n.Data)
			return
		}
		n, size, contentMd5, err := needle.CreateNeedleFromRequest(r, false, 1<<20, new(bytes.Buffer))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if _, err := topology.ReplicatedWrite(context.WithoutCancel(r.Context()), masterFn, dialOption, store, volumeID, n, r, nil, contentMd5, ""); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, `{"size":%d,"eTag":%q}`, size, n.Etag())
	}
}

func (c *cluster) write(host, data string) error {
	resp, err := c.client.Post("http://"+host+":8080"+fileID, "application/octet-stream", bytes.NewReader([]byte(data)))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("%s: %s", resp.Status, body)
	}
	return nil
}

func (c *cluster) read(host string) string {
	resp, err := c.client.Get("http://" + host + ":8080" + fileID)
	require.NoError(c.t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(c.t, err)
	return string(body)
}

// The wiki, Replication: "all the writes are strongly consistent and all N replica
// should be successful." Blob-Store-Architecture: "To update, send another POST request with
// updated blob content."
//
// The volume server that gets a write stores it and sends it to the replicas at the
// same time, and nothing orders two writes of one file id. When two clients update a
// file through different servers, each server can store its own client's data first
// and the other's second. Both clients get 201, and the replicas keep different data
// for good: reads depend on the server that answers, and volume.check.disk -apply
// repairs nothing, as no replica misses the file id.
func TestConcurrentUpdatesLeaveReplicasDifferent(t *testing.T) {
	skipUpstreamBug(t, "two concurrent updates of one file id both succeed and leave the replicas with different data")
	a, b := volumeHosts[0], volumeHosts[1]

	t.Run("control one after the other", func(t *testing.T) {
		c := newCluster(t)
		require.NoError(t, c.write(a, "from client 1"))
		require.NoError(t, c.write(b, "from client 2"))
		assert.Equal(t, "from client 2", c.read(a))
		assert.Equal(t, "from client 2", c.read(b))
	})

	t.Run("at the same time", func(t *testing.T) {
		c := newCluster(t)
		require.NoError(t, c.write(a, "the first data"))

		// The network between the two servers is slow until each has stored the
		// write of its own client, or for two seconds if one of them waits.
		c.vnet.Hold(hostAddr(a), hostAddr(b))
		c.vnet.Hold(hostAddr(b), hostAddr(a))
		results := make(chan error, 2)
		go func() { results <- c.write(a, "from client 1") }()
		go func() { results <- c.write(b, "from client 2") }()
		for start := time.Now(); time.Since(start) < 2*time.Second; time.Sleep(5 * time.Millisecond) {
			if c.read(a) == "from client 1" && c.read(b) == "from client 2" {
				break
			}
		}
		c.vnet.ReleaseAll()
		require.NoError(t, <-results)
		require.NoError(t, <-results)

		assert.Equal(t, c.read(a), c.read(b), "both updates succeeded, so the replicas must hold the same data")
	})
}
