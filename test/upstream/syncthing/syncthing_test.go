//go:build noassets

// Syncthing builds outside its own repository only without its web pages:
//
//	ANTLION_UPSTREAM_BUGS=1 go test -tags noassets ./...
package syncthing_test

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/syncthing/syncthing/lib/config"
	"github.com/syncthing/syncthing/lib/events"
	"github.com/syncthing/syncthing/lib/model"
	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/syncthing"

	"github.com/amikai/antlion/wiretest"
)

// These tests run two Syncthing models in one process, each with a real folder
// and a real database. They speak the Block Exchange Protocol over a wiretest
// network. Files and SQLite do real I/O, so the clock is the real one.

const folderID = "f"

type device struct {
	model.Model
	id    protocol.DeviceID
	addr  net.Addr
	dir   string
	conns int
}

func (d *device) path(name string) string { return filepath.Join(d.dir, name) }

// scan makes the device notice what changed in its folder.
func (d *device) scan(t *testing.T) {
	t.Helper()
	require.NoError(t, d.ScanFolder(folderID))
}

// files returns the content of every file in the folder by its relative path.
// Directories end in a slash, and Syncthing's own directories are left out.
func (d *device) files(t *testing.T) map[string]string {
	t.Helper()
	files := map[string]string{}
	err := filepath.WalkDir(d.dir, func(path string, e os.DirEntry, err error) error {
		if err != nil || path == d.dir {
			return err
		}
		name, err := filepath.Rel(d.dir, path)
		if err != nil {
			return err
		}
		if e.IsDir() {
			if name == ".stfolder" || name == ".stversions" {
				return filepath.SkipDir
			}
			files[name+"/"] = ""
			return nil
		}
		content, err := os.ReadFile(path)
		files[name] = string(content)
		return err
	})
	require.NoError(t, err)
	return files
}

// contents returns the contents of the files in dir, whatever their names are.
func contents(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil
	}
	require.NoError(t, err)
	var all []string
	for _, e := range entries {
		if e.Type().IsRegular() {
			b, err := os.ReadFile(filepath.Join(dir, e.Name()))
			require.NoError(t, err)
			all = append(all, string(b))
		}
	}
	return all
}

type pair struct {
	vnet *wiretest.Net
	ln   *wiretest.StreamListener
	a, b *device
}

// newPair starts two devices that share a folder and are not connected yet.
// configureB changes the folder of b and may be nil.
func newPair(t *testing.T, configureB func(*config.FolderConfiguration)) *pair {
	t.Helper()
	vnet := wiretest.NewNet(1)
	t.Cleanup(func() { vnet.Close() })
	ln := vnet.MustListen("tcp", "10.0.0.2:22000")
	idA, idB := protocol.NewDeviceID([]byte("a")), protocol.NewDeviceID([]byte("b"))
	return &pair{
		vnet: vnet,
		ln:   ln,
		a:    newDevice(t, idA, idB, &net.TCPAddr{IP: net.IPv4(10, 0, 0, 1)}, nil),
		b:    newDevice(t, idB, idA, ln.Addr(), configureB),
	}
}

func newDevice(t *testing.T, id, peer protocol.DeviceID, addr net.Addr, configure func(*config.FolderConfiguration)) *device {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	dir := t.TempDir()

	cfg := config.New(id)
	cfg.Options.MinHomeDiskFree.Value = 0
	for _, dev := range []protocol.DeviceID{id, peer} {
		d := cfg.Defaults.Device.Copy()
		d.DeviceID = dev
		cfg.SetDevice(d)
	}
	folder := cfg.Defaults.Folder.Copy()
	folder.ID, folder.Path = folderID, dir
	folder.FSWatcherEnabled = false // the tests scan by hand
	folder.PullerDelayS = 0
	folder.MinDiskFree.Value = 0
	folder.Devices = []config.FolderDeviceConfiguration{{DeviceID: id}, {DeviceID: peer}}
	if configure != nil {
		configure(&folder)
	}
	require.NoError(t, os.Mkdir(filepath.Join(dir, ".stfolder"), 0o755))
	cfg.SetFolder(folder)

	// Index updates are sent when an event tells about a local change.
	evLogger := events.NewLogger()
	evDone := make(chan struct{})
	go func() { defer close(evDone); _ = evLogger.Serve(ctx) }()
	wrapper := config.Wrap(filepath.Join(t.TempDir(), "config.xml"), cfg, id, evLogger)
	db, err := syncthing.OpenDatabase(filepath.Join(t.TempDir(), "db"), time.Hour)
	require.NoError(t, err)
	m := model.NewModel(wrapper, id, db, nil, evLogger, protocol.NewKeyGenerator())
	wrapperDone, modelDone := make(chan struct{}), make(chan struct{})
	go func() { defer close(wrapperDone); _ = wrapper.Serve(ctx) }()
	go func() { defer close(modelDone); _ = m.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-modelDone
		<-wrapperDone
		<-evDone
		_ = db.Close()
	})
	d := &device{Model: m, id: id, addr: addr, dir: dir}
	require.Eventually(t, func() bool { return m.ScanFolder(folderID) == nil }, 10*time.Second, 10*time.Millisecond)
	return d
}

// connInfo is what Syncthing's connection service knows about a connection.
type connInfo struct {
	net.Conn
	id    string
	since time.Time
}

func (connInfo) Type() string               { return "wiretest" }
func (connInfo) Transport() string          { return "tcp" }
func (connInfo) IsLocal() bool              { return true }
func (connInfo) Priority() int              { return 10 }
func (connInfo) Crypto() string             { return "none" }
func (c connInfo) String() string           { return c.id }
func (c connInfo) ConnectionID() string     { return c.id }
func (c connInfo) EstablishedAt() time.Time { return c.since }

// connect does the work of Syncthing's connection service, without TLS.
func (p *pair) connect(t *testing.T) {
	t.Helper()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := p.ln.Accept()
		if err == nil {
			accepted <- c
		}
	}()
	ca, err := p.vnet.DialFromContext(t.Context(), "tcp", p.a.addr.String(), p.ln.Addr().String())
	require.NoError(t, err)
	cb := <-accepted
	p.a.conns++
	id, now := string(rune('0'+p.a.conns)), time.Now()
	add := func(d *device, peer protocol.DeviceID, c net.Conn) {
		info := connInfo{Conn: c, id: id, since: now}
		conn := protocol.NewConnection(peer, c, c, c, d, info, protocol.CompressionNever, protocol.NewKeyGenerator())
		d.AddConnection(conn, protocol.Hello{DeviceName: "peer", ClientName: "syncthing", ClientVersion: "v2.2.0"})
	}
	add(p.a, p.b.id, ca)
	add(p.b, p.a.id, cb)
}

// disconnect breaks the connection and waits until both devices noticed.
func (p *pair) disconnect(t *testing.T) {
	t.Helper()
	require.Equal(t, 1, p.vnet.ResetConnections(p.ln.Addr()))
	require.Eventually(t, func() bool {
		return !p.a.ConnectedTo(p.b.id) && !p.b.ConnectedTo(p.a.id)
	}, 10*time.Second, 10*time.Millisecond)
}

// waitInSync waits until both devices need nothing more from each other.
func (p *pair) waitInSync(t *testing.T) bool {
	t.Helper()
	return assert.EventuallyWithT(t, func(c *assert.CollectT) {
		for _, d := range []struct {
			name string
			*device
			peer protocol.DeviceID
		}{{"a", p.a, p.b.id}, {"b", p.b, p.a.id}} {
			// What the device itself still has to do.
			need, err := d.NeedSize(folderID, protocol.LocalDeviceID)
			require.NoError(c, err)
			assert.Zero(c, need.TotalItems(), "device %s is out of sync", d.name)
			errs, err := d.FolderErrors(folderID)
			require.NoError(c, err)
			assert.Empty(c, errs, "device %s", d.name)
			// Both know the same latest version of everything.
			mine, err := d.RemoteSequences(folderID)
			require.NoError(c, err)
			other := p.a
			if d.device == p.a {
				other = p.b
			}
			seq, err := other.Sequence(folderID, protocol.LocalDeviceID)
			require.NoError(c, err)
			assert.Equal(c, seq, mine[d.peer], "device %s has not seen every change", d.name)
		}
	}, 15*time.Second, 50*time.Millisecond)
}

func skipUpstreamBug(t *testing.T, reason string) {
	t.Helper()
	if os.Getenv("ANTLION_UPSTREAM_BUGS") == "" {
		t.Skip("upstream bug in syncthing/syncthing v2.2.0, " + reason)
	}
}

// A file that took the place of a directory is lost without a trace when another
// device deletes the directory in the meantime. The documentation promises that
// a changed file becomes a conflict copy "if the conflict is between a
// modification and a deletion of the file, and the deletion wins the conflict
// resolution". (https://docs.syncthing.net/users/syncing.html)
// The control differs only in that the name was a file on both devices before,
// and there the conflict copy is made.
func TestSyncthingFileInPlaceOfDeletedDirectoryIsLost(t *testing.T) {
	skipUpstreamBug(t, "not reported yet: a file that replaced a directory is deleted without a conflict copy when another device deletes the directory")

	for _, tc := range []struct {
		name string
		old  func(path string) error // what both devices have at first
	}{
		{"control, it was a file", func(path string) error { return os.WriteFile(path, []byte("old"), 0o644) }},
		{"it was a directory", func(path string) error { return os.Mkdir(path, 0o755) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newPair(t, nil)
			require.NoError(t, tc.old(p.a.path("notes")))
			p.a.scan(t)
			p.connect(t)
			require.True(t, p.waitInSync(t))
			require.Equal(t, p.a.files(t), p.b.files(t))

			// While the devices cannot reach each other, a puts a new file in
			// that place, and b deletes the old item a little later.
			p.disconnect(t)
			require.NoError(t, os.Remove(p.a.path("notes")))
			require.NoError(t, os.WriteFile(p.a.path("notes"), []byte("important"), 0o644))
			p.a.scan(t)
			time.Sleep(1100 * time.Millisecond) // the later change wins, in whole seconds
			require.NoError(t, os.Remove(p.b.path("notes")))
			p.b.scan(t)

			p.connect(t)
			p.waitInSync(t)
			assert.Contains(t, contents(t, p.a.dir), "important", "device a lost its new file")
		})
	}
}

// File versioning keeps no old version when the file became a directory on the
// other device and that directory is gone too by the time the devices connect.
// The documentation says that Syncthing "supports archiving the old version of a
// file when it is deleted or replaced with a newer version from the cluster".
// (https://docs.syncthing.net/users/versioning.html)
func TestSyncthingVersioningSkipsFileThatBecameDirectory(t *testing.T) {
	skipUpstreamBug(t, "not reported yet: file versioning keeps no copy of a file that was replaced by a directory and then deleted")

	for _, tc := range []struct {
		name      string
		directory bool // the file is a directory for a moment before it is deleted
	}{
		{"control, deleted", false},
		{"replaced by a directory, then deleted", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newPair(t, func(f *config.FolderConfiguration) {
				f.Versioning.Type = "trashcan"
				f.Versioning.Params = map[string]string{"cleanoutDays": "0"}
			})
			require.NoError(t, os.WriteFile(p.a.path("notes"), []byte("important"), 0o644))
			p.a.scan(t)
			p.connect(t)
			require.True(t, p.waitInSync(t))
			require.Equal(t, p.a.files(t), p.b.files(t))

			p.disconnect(t)
			require.NoError(t, os.Remove(p.a.path("notes")))
			if tc.directory {
				require.NoError(t, os.Mkdir(p.a.path("notes"), 0o755))
				p.a.scan(t)
				require.NoError(t, os.Remove(p.a.path("notes")))
			}
			p.a.scan(t)

			p.connect(t)
			require.True(t, p.waitInSync(t))
			require.Empty(t, p.b.files(t))
			assert.Contains(t, contents(t, p.b.path(".stversions")), "important", "device b kept no version")
		})
	}
}

// A receive-only folder stays out of sync, with an error that every retry
// repeats, when another device deletes a directory in which the receive-only
// device has a file of its own. The documentation says about receive-only
// folders: "Much like a send-receive folder, any local modifications are
// preserved and do not cause the folder to become “out of sync”."
// (https://docs.syncthing.net/users/foldertypes.html)
// The control has the local file outside the directory.
func TestSyncthingReceiveOnlyStuckOnDeletedDirectory(t *testing.T) {
	skipUpstreamBug(t, "not reported yet: a receive-only folder stays out of sync when a directory that holds a local addition is deleted elsewhere")

	for _, tc := range []struct{ name, local string }{
		{"control, local file elsewhere", "local.txt"},
		{"local file in the directory", "dir/local.txt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newPair(t, func(f *config.FolderConfiguration) { f.Type = config.FolderTypeReceiveOnly })
			require.NoError(t, os.Mkdir(p.a.path("dir"), 0o755))
			require.NoError(t, os.WriteFile(p.a.path("dir/shared.txt"), []byte("shared"), 0o644))
			p.a.scan(t)
			p.connect(t)
			require.True(t, p.waitInSync(t))
			require.Equal(t, p.a.files(t), p.b.files(t))

			require.NoError(t, os.WriteFile(p.b.path(tc.local), []byte("local"), 0o644))
			p.b.scan(t)
			require.NoError(t, os.RemoveAll(p.a.path("dir")))
			p.a.scan(t)

			p.waitInSync(t)
			assert.Equal(t, "local", p.b.files(t)[tc.local], "the local file must stay")
		})
	}
}
