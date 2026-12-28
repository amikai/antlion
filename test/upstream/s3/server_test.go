package s3_test

import (
	"bytes"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type object struct {
	data []byte
	etag string
}

// server is a small S3 server with one bucket and one version per object. Like
// a real MinIO server, it forgets a multipart upload once it is completed.
type server struct {
	http *http.Server

	// before runs ahead of each request, without the lock held.
	before func(w http.ResponseWriter, r *http.Request)
	// refuse, when set, picks the requests that get AccessDenied.
	refuse func(r *http.Request) bool
	// after runs once a request was carried out, before the reply is sent.
	after func(r *http.Request)

	mu      sync.Mutex
	objects map[string]object
	uploads map[string]map[int][]byte
}

func newServer(l net.Listener) *server {
	s := &server{objects: map[string]object{}, uploads: map[string]map[int][]byte{}}
	s.http = &http.Server{Handler: s}
	go s.http.Serve(l)
	return s
}

func (s *server) put(name string, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[name] = object{data, etag(data)}
}

func (s *server) object(name string) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.objects[name].data
}

func etag(data []byte) string {
	sum := md5.Sum(data)
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

func fail(w http.ResponseWriter, status int, code string) {
	w.WriteHeader(status)
	fmt.Fprintf(w, "<Error><Code>%s</Code><Message>%s</Message></Error>", code, code)
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.before != nil {
		s.before(w, r)
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return // the connection broke in the middle of the request
	}
	if strings.HasPrefix(r.Header.Get("X-Amz-Content-Sha256"), "STREAMING-") {
		body = decodeChunks(body)
	}

	rec := &recorder{header: w.Header(), status: http.StatusOK}
	if s.refuse != nil && s.refuse(r) {
		fail(rec, http.StatusForbidden, "AccessDenied")
	} else {
		s.handle(rec, r, body)
	}
	if s.after != nil {
		s.after(r)
	}
	w.WriteHeader(rec.status)
	w.Write(rec.body.Bytes())
}

func (s *server) handle(w http.ResponseWriter, r *http.Request, body []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()

	name := r.URL.Path
	query := r.URL.Query()
	id := query.Get("uploadId")
	switch {
	case r.Method == http.MethodPost && query.Has("uploads"):
		id = fmt.Sprint("upload-", len(s.uploads)+1)
		s.uploads[id] = map[int][]byte{}
		fmt.Fprintf(w, "<InitiateMultipartUploadResult><UploadId>%s</UploadId></InitiateMultipartUploadResult>", id)
	case id != "" && s.uploads[id] == nil:
		fail(w, http.StatusNotFound, "NoSuchUpload")
	case r.Method == http.MethodPut && id != "":
		n, _ := strconv.Atoi(query.Get("partNumber"))
		s.uploads[id][n] = body
		w.Header().Set("ETag", etag(body))
	case r.Method == http.MethodPost && id != "":
		var data, sums []byte
		parts := s.uploads[id]
		for n := 1; n <= len(parts); n++ {
			data = append(data, parts[n]...)
			sum := md5.Sum(parts[n])
			sums = append(sums, sum[:]...)
		}
		tag := fmt.Sprintf("%x-%d", md5.Sum(sums), len(parts))
		s.objects[name] = object{data, `"` + tag + `"`}
		s.uploads[id] = nil
		w.Header().Set("ETag", `"`+tag+`"`)
		fmt.Fprintf(w, "<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>o</Key><ETag>%s</ETag></CompleteMultipartUploadResult>", tag)
	case r.Method == http.MethodDelete && id != "":
		s.uploads[id] = nil
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPut:
		s.objects[name] = object{body, etag(body)}
		w.Header().Set("ETag", etag(body))
	case r.Method == http.MethodGet && query.Get("list-type") == "2":
		fmt.Fprint(w, "<ListBucketResult>")
		for _, name := range slices.Sorted(maps.Keys(s.objects)) {
			_, key, _ := strings.Cut(name[1:], "/")
			fmt.Fprintf(w, "<Contents><Key>%s</Key></Contents>", key)
		}
		fmt.Fprint(w, "</ListBucketResult>")
	default:
		obj, ok := s.objects[name]
		if !ok {
			fail(w, http.StatusNotFound, "NoSuchKey")
			return
		}
		if match := r.Header.Get("If-Match"); match != "" && strings.Trim(match, `"`) != strings.Trim(obj.etag, `"`) {
			fail(w, http.StatusPreconditionFailed, "PreconditionFailed")
			return
		}
		data := obj.data
		w.Header().Set("ETag", obj.etag)
		w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		if from, ok := strings.CutPrefix(r.Header.Get("Range"), "bytes="); ok {
			first, last, _ := strings.Cut(from, "-")
			start, _ := strconv.Atoi(first)
			end := len(data) - 1
			if n, err := strconv.Atoi(last); err == nil {
				end = min(n, end)
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
			data = data[start : end+1]
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusPartialContent)
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		if r.Method == http.MethodGet {
			w.Write(data)
		}
	}
}

// decodeChunks takes the payload out of a body with a streaming signature:
// chunks of "<hex size>;chunk-signature=...\r\n<data>\r\n" up to one of size 0.
func decodeChunks(body []byte) []byte {
	var data []byte
	for {
		line, rest, ok := bytes.Cut(body, []byte("\r\n"))
		size, _, _ := bytes.Cut(line, []byte(";"))
		n, err := strconv.ParseInt(string(size), 16, 64)
		if !ok || err != nil || n == 0 {
			return data
		}
		data = append(data, rest[:n]...)
		body = rest[n+2:]
	}
}

// recorder keeps a reply until the server decides to send it.
type recorder struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (r *recorder) Header() http.Header         { return r.header }
func (r *recorder) WriteHeader(status int)      { r.status = status }
func (r *recorder) Write(p []byte) (int, error) { return r.body.Write(p) }
