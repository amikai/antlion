package examples_test

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"io"
	"io/fs"
	"net"
	"path"
	"slices"
	"sync"
	"testing"
	"testing/fstest"
	"testing/synctest"
	"time"

	"github.com/amikai/testkit/wiretest"
	"github.com/pkg/sftp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const sftpServerAddr = "10.0.1.1:2022"

func TestSFTPFilesystemConformance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		vnet := wiretest.NewNet(1)
		vnet.SetStreamConfig(wiretest.StreamConfig{
			MaxSegment: 17,
			MinDelay:   time.Millisecond,
		})

		ln := vnet.MustListen("tcp", sftpServerAddr)
		stopServer := sftpServeInMem(ln)

		cliConn, err := vnet.Dialer("10.0.0.1").DialContext(t.Context(), "tcp", sftpServerAddr)
		require.NoError(t, err)
		cli, err := sftp.NewClientPipe(cliConn, cliConn)
		require.NoError(t, err)

		defer func() {
			_ = cli.Close()
			_ = cliConn.Close()
			_ = ln.Close()
			_ = vnet.Close()
			stopServer()
		}()

		wantPayload := sftpSeedTree(t, cli)
		fsys := sftpFS{client: cli}

		require.NoError(t, fstest.TestFS(
			fsys,
			"README.txt",
			"config/service.json",
			"assets/deep/payload.bin",
		))

		gotPayload, err := fs.ReadFile(fsys, "assets/deep/payload.bin")
		require.NoError(t, err)
		assert.True(t, bytes.Equal(wantPayload, gotPayload))
	})
}

func TestSFTPFSTestCatchesSingleReadBug(t *testing.T) {
	t.Run("short_frame_read", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			srvPipe, cliPipe := wiretest.NewPipePair()
			srvDone := make(chan struct{})
			go func() {
				defer close(srvDone)
				srv := sftp.NewRequestServer(srvPipe, sftp.InMemHandler())
				_ = srv.Serve()
				_ = srv.Close()
			}()

			unsegConn := &sftpSingleReadFrameConn{Conn: cliPipe}
			unsegCli, err := sftp.NewClientPipe(unsegConn, unsegConn)
			require.NoError(t, err)
			sftpSeedTree(t, unsegCli)

			require.NoError(t, fstest.TestFS(
				sftpFS{client: unsegCli},
				"README.txt",
				"config/service.json",
				"assets/deep/payload.bin",
			))
			_ = unsegCli.Close()
			_ = cliPipe.Close()
			_ = srvPipe.Close()
			<-srvDone

			vnet := wiretest.NewNet(1)
			vnet.SetStreamConfig(wiretest.StreamConfig{
				MaxSegment: 200,
				MinDelay:   time.Millisecond,
			})
			ln := vnet.MustListen("tcp", sftpServerAddr)
			stopServer := sftpServeInMem(ln)

			seedConn, err := vnet.Dialer("10.0.0.2").DialContext(t.Context(), "tcp", sftpServerAddr)
			require.NoError(t, err)
			seedCli, err := sftp.NewClientPipe(seedConn, seedConn)
			require.NoError(t, err)
			sftpSeedTree(t, seedCli)
			_ = seedCli.Close()
			_ = seedConn.Close()

			rawConn, err := vnet.Dialer("10.0.0.1").DialContext(t.Context(), "tcp", sftpServerAddr)
			require.NoError(t, err)
			segConn := &sftpSingleReadFrameConn{Conn: rawConn}
			segCli, err := sftp.NewClientPipe(segConn, segConn)
			require.NoError(t, err)

			defer func() {
				_ = segCli.Close()
				_ = rawConn.Close()
				_ = ln.Close()
				_ = vnet.Close()
				stopServer()
			}()

			segFS := sftpFS{client: segCli}
			readme, err := fs.ReadFile(segFS, "README.txt")
			require.NoError(t, err)
			require.NotEmpty(t, readme)

			err = fstest.TestFS(
				segFS,
				"README.txt",
				"config/service.json",
				"assets/deep/payload.bin",
			)
			require.Error(t, err)
		})
	})

	t.Run("readdir_eof_contract", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			vnet := wiretest.NewNet(1)
			vnet.SetStreamConfig(wiretest.StreamConfig{
				MaxSegment: 17,
				MinDelay:   time.Millisecond,
			})
			ln := vnet.MustListen("tcp", sftpServerAddr)
			stopServer := sftpServeInMem(ln)

			cliConn, err := vnet.Dialer("10.0.0.1").DialContext(t.Context(), "tcp", sftpServerAddr)
			require.NoError(t, err)
			cli, err := sftp.NewClientPipe(cliConn, cliConn)
			require.NoError(t, err)

			defer func() {
				_ = cli.Close()
				_ = cliConn.Close()
				_ = ln.Close()
				_ = vnet.Close()
				stopServer()
			}()

			wantPayload := sftpSeedTree(t, cli)
			buggyFS := sftpFS{client: cli, omitReadDirEOF: true}

			gotPayload, err := fs.ReadFile(buggyFS, "assets/deep/payload.bin")
			require.NoError(t, err)
			require.True(t, bytes.Equal(wantPayload, gotPayload))
			entries, err := fs.ReadDir(buggyFS, ".")
			require.NoError(t, err)
			require.Len(t, entries, 3)

			err = fstest.TestFS(
				buggyFS,
				"README.txt",
				"config/service.json",
				"assets/deep/payload.bin",
			)
			require.Error(t, err)
		})
	})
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
	return wg.Wait
}

func sftpSeedTree(t *testing.T, cli *sftp.Client) []byte {
	t.Helper()
	require.NoError(t, cli.MkdirAll("/config"))
	require.NoError(t, cli.MkdirAll("/assets/deep"))

	payload := make([]byte, 2048)
	for i := range payload {
		payload[i] = byte((i*37 + 13) % 251)
	}

	sftpWriteFile(t, cli, "/README.txt", []byte("sftp virtual network conformance test\n"))
	sftpWriteFile(t, cli, "/config/service.json", []byte(`{"listen":"10.0.1.1:2022","retries":3}`+"\n"))
	sftpWriteFile(t, cli, "/assets/deep/payload.bin", payload)
	return payload
}

func sftpWriteFile(t *testing.T, cli *sftp.Client, remotePath string, content []byte) {
	t.Helper()
	f, err := cli.Create(remotePath)
	require.NoError(t, err)
	_, err = f.Write(content)
	require.NoError(t, err)
	require.NoError(t, f.Close())
}

type sftpSingleReadFrameConn struct {
	net.Conn
	pending []byte
}

func (c *sftpSingleReadFrameConn) Read(p []byte) (int, error) {
	if len(c.pending) == 0 {
		var hdr [4]byte
		if _, err := io.ReadFull(c.Conn, hdr[:]); err != nil {
			return 0, err
		}
		bodyLen := int(binary.BigEndian.Uint32(hdr[:]))
		frame := make([]byte, 4+bodyLen)
		copy(frame[:4], hdr[:])
		n, err := c.Conn.Read(frame[4:])
		if err != nil {
			return 0, err
		}
		if n < bodyLen {
			return 0, io.ErrUnexpectedEOF
		}
		c.pending = frame
	}
	n := copy(p, c.pending)
	c.pending = c.pending[n:]
	return n, nil
}

type sftpFS struct {
	client         *sftp.Client
	omitReadDirEOF bool
}

func (s sftpFS) Open(name string) (fs.File, error) {
	remote, err := sftpRemotePath("open", name)
	if err != nil {
		return nil, err
	}
	info, err := s.client.Stat(remote)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: name, Err: err}
	}
	wrapped := sftpWrapInfo(name, info)
	if info.IsDir() {
		return &sftpDirFile{
			client:         s.client,
			name:           name,
			remote:         remote,
			info:           wrapped,
			omitReadDirEOF: s.omitReadDirEOF,
		}, nil
	}
	f, err := s.client.Open(remote)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: name, Err: err}
	}
	return &sftpRegularFile{file: f, info: wrapped}, nil
}

func (s sftpFS) Stat(name string) (fs.FileInfo, error) {
	remote, err := sftpRemotePath("stat", name)
	if err != nil {
		return nil, err
	}
	info, err := s.client.Stat(remote)
	if err != nil {
		return nil, &fs.PathError{Op: "stat", Path: name, Err: err}
	}
	return sftpWrapInfo(name, info), nil
}

func (s sftpFS) ReadDir(name string) ([]fs.DirEntry, error) {
	remote, err := sftpRemotePath("readdir", name)
	if err != nil {
		return nil, err
	}
	return sftpListSorted(s.client, name, remote)
}

func sftpRemotePath(op, name string) (string, error) {
	if !fs.ValidPath(name) {
		return "", &fs.PathError{Op: op, Path: name, Err: fs.ErrInvalid}
	}
	if name == "." {
		return "/", nil
	}
	return "/" + name, nil
}

func sftpListSorted(cli *sftp.Client, name, remote string) ([]fs.DirEntry, error) {
	infos, err := cli.ReadDir(remote)
	if err != nil {
		return nil, &fs.PathError{Op: "readdir", Path: name, Err: err}
	}
	slices.SortFunc(infos, func(a, b fs.FileInfo) int {
		return cmp.Compare(a.Name(), b.Name())
	})
	entries := make([]fs.DirEntry, 0, len(infos))
	for _, info := range infos {
		if info.Name() == "." || info.Name() == ".." {
			continue
		}
		entries = append(entries, fs.FileInfoToDirEntry(info))
	}
	return entries, nil
}

type sftpNamedInfo struct {
	fs.FileInfo
	base string
}

func (i sftpNamedInfo) Name() string { return i.base }

func sftpWrapInfo(name string, info fs.FileInfo) fs.FileInfo {
	if name == "." {
		return sftpNamedInfo{FileInfo: info, base: "."}
	}
	return sftpNamedInfo{FileInfo: info, base: path.Base(name)}
}

type sftpRegularFile struct {
	file   *sftp.File
	info   fs.FileInfo
	closed bool
}

func (f *sftpRegularFile) Stat() (fs.FileInfo, error) {
	if f.closed {
		return nil, fs.ErrClosed
	}
	return f.info, nil
}

func (f *sftpRegularFile) Read(p []byte) (int, error) {
	if f.closed {
		return 0, fs.ErrClosed
	}
	return f.file.Read(p)
}

func (f *sftpRegularFile) ReadAt(p []byte, off int64) (int, error) {
	if f.closed {
		return 0, fs.ErrClosed
	}
	return f.file.ReadAt(p, off)
}

func (f *sftpRegularFile) Seek(offset int64, whence int) (int64, error) {
	if f.closed {
		return 0, fs.ErrClosed
	}
	return f.file.Seek(offset, whence)
}

func (f *sftpRegularFile) Close() error {
	if f.closed {
		return fs.ErrClosed
	}
	f.closed = true
	return f.file.Close()
}

type sftpDirFile struct {
	client         *sftp.Client
	name           string
	remote         string
	info           fs.FileInfo
	entries        []fs.DirEntry
	loaded         bool
	offset         int
	closed         bool
	omitReadDirEOF bool
}

func (d *sftpDirFile) Stat() (fs.FileInfo, error) {
	if d.closed {
		return nil, fs.ErrClosed
	}
	return d.info, nil
}

func (d *sftpDirFile) Read([]byte) (int, error) {
	return 0, &fs.PathError{Op: "read", Path: d.name, Err: fs.ErrInvalid}
}

func (d *sftpDirFile) ReadDir(n int) ([]fs.DirEntry, error) {
	if d.closed {
		return nil, fs.ErrClosed
	}
	if !d.loaded {
		entries, err := sftpListSorted(d.client, d.name, d.remote)
		if err != nil {
			return nil, err
		}
		d.entries = entries
		d.loaded = true
	}
	if n <= 0 {
		out := d.entries[d.offset:]
		d.offset = len(d.entries)
		return out, nil
	}
	if d.offset >= len(d.entries) {
		if d.omitReadDirEOF {
			return nil, nil
		}
		return nil, io.EOF
	}
	end := min(d.offset+n, len(d.entries))
	out := d.entries[d.offset:end]
	d.offset = end
	if d.offset >= len(d.entries) && !d.omitReadDirEOF {
		return out, io.EOF
	}
	return out, nil
}

func (d *sftpDirFile) Close() error {
	if d.closed {
		return fs.ErrClosed
	}
	d.closed = true
	return nil
}
