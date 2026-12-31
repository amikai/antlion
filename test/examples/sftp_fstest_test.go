package examples_test

import (
	"cmp"
	"io"
	"io/fs"
	"net"
	"slices"
	"sync"
	"testing"
	"testing/fstest"
	"testing/synctest"
	"time"

	"github.com/amikai/antlion/wiretest"
	"github.com/pkg/sftp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const sftpServerAddr = "10.0.1.1:2022"

var sftpFiles = []string{"README.txt", "config/service.json", "assets/deep/payload.bin"}

func TestSFTPFilesystemConformance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cli := sftpNewTestClient(t, 17)
		wantPayload := sftpSeedTree(t, cli)
		fsys := sftpFS{client: cli}

		require.NoError(t, fstest.TestFS(fsys, sftpFiles...))

		gotPayload, err := fs.ReadFile(fsys, "assets/deep/payload.bin")
		require.NoError(t, err)
		assert.Equal(t, wantPayload, gotPayload)
	})
}

func TestSFTPFSTestCatchesReadDirEOFBug(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cli := sftpNewTestClient(t, 17)
		wantPayload := sftpSeedTree(t, cli)
		buggy := sftpFS{client: cli, omitReadDirEOF: true}

		gotPayload, err := fs.ReadFile(buggy, "assets/deep/payload.bin")
		require.NoError(t, err)
		assert.Equal(t, wantPayload, gotPayload)
		entries, err := fs.ReadDir(buggy, ".")
		require.NoError(t, err)
		assert.Len(t, entries, 3)

		err = fstest.TestFS(buggy, sftpFiles...)
		require.Error(t, err)
		assert.ErrorContains(t, err, "ReadDir")
	})
}

func sftpNewTestClient(t *testing.T, segment int) *sftp.Client {
	t.Helper()
	vnet := wiretest.NewNet(1)
	t.Cleanup(func() { _ = vnet.Close() })
	vnet.SetStreamConfig(wiretest.StreamConfig{
		MinSegment: segment,
		MaxSegment: segment,
		MinDelay:   time.Millisecond,
	})

	ln := vnet.MustListen("tcp", sftpServerAddr)
	t.Cleanup(sftpServeInMem(ln))

	conn, err := vnet.NewHost("10.0.0.1").DialContext(t.Context(), "tcp", sftpServerAddr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	cli, err := sftp.NewClientPipe(conn, conn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

func sftpServeInMem(ln net.Listener) func() {
	handler := sftp.InMemHandler()
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Go(func() {
				srv := sftp.NewRequestServer(conn, handler)
				_ = srv.Serve()
				_ = srv.Close()
			})
		}
	})
	return func() {
		_ = ln.Close()
		wg.Wait()
	}
}

func sftpSeedTree(t *testing.T, cli *sftp.Client) []byte {
	t.Helper()
	require.NoError(t, cli.MkdirAll("/config"))
	require.NoError(t, cli.MkdirAll("/assets/deep"))

	payload := make([]byte, 2048)
	for i := range payload {
		payload[i] = byte((i*37 + 13) % 251)
	}
	for name, content := range map[string][]byte{
		"/README.txt":              []byte("sftp virtual network conformance test\n"),
		"/config/service.json":     []byte(`{"listen":"10.0.1.1:2022","retries":3}` + "\n"),
		"/assets/deep/payload.bin": payload,
	} {
		f, err := cli.Create(name)
		require.NoError(t, err)
		_, err = f.Write(content)
		require.NoError(t, err)
		require.NoError(t, f.Close())
	}
	return payload
}

type sftpFS struct {
	client         *sftp.Client
	omitReadDirEOF bool
}

func (s sftpFS) Open(name string) (fs.File, error) {
	if !fs.ValidPath(name) {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrInvalid}
	}
	remote := "/" + name
	if name == "." {
		remote = "/"
	}
	info, err := s.client.Stat(remote)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: name, Err: err}
	}
	if !info.IsDir() {
		f, err := s.client.Open(remote)
		if err != nil {
			return nil, &fs.PathError{Op: "open", Path: name, Err: err}
		}
		return f, nil
	}

	infos, err := s.client.ReadDir(remote)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: name, Err: err}
	}
	slices.SortFunc(infos, func(a, b fs.FileInfo) int { return cmp.Compare(a.Name(), b.Name()) })
	entries := make([]fs.DirEntry, 0, len(infos))
	for _, info := range infos {
		entries = append(entries, fs.FileInfoToDirEntry(info))
	}
	if name == "." {
		info = sftpRootInfo{info}
	}
	return &sftpDir{name: name, info: info, entries: entries, omitEOF: s.omitReadDirEOF}, nil
}

type sftpRootInfo struct{ fs.FileInfo }

func (sftpRootInfo) Name() string { return "." }

type sftpDir struct {
	name    string
	info    fs.FileInfo
	entries []fs.DirEntry
	closed  bool
	omitEOF bool
}

func (d *sftpDir) Stat() (fs.FileInfo, error) {
	if d.closed {
		return nil, fs.ErrClosed
	}
	return d.info, nil
}

func (d *sftpDir) Read([]byte) (int, error) {
	err := fs.ErrInvalid
	if d.closed {
		err = fs.ErrClosed
	}
	return 0, &fs.PathError{Op: "read", Path: d.name, Err: err}
}

func (d *sftpDir) ReadDir(n int) ([]fs.DirEntry, error) {
	if d.closed {
		return nil, fs.ErrClosed
	}
	if n <= 0 {
		out := d.entries
		d.entries = nil
		return out, nil
	}
	if len(d.entries) == 0 {
		if d.omitEOF {
			return nil, nil
		}
		return nil, io.EOF
	}
	k := min(n, len(d.entries))
	out := slices.Clone(d.entries[:k])
	d.entries = d.entries[k:]
	return out, nil
}

func (d *sftpDir) Close() error {
	if d.closed {
		return fs.ErrClosed
	}
	d.closed = true
	return nil
}
