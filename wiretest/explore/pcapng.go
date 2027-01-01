package explore

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/amikai/antlion/internal/lock"
	"github.com/amikai/antlion/wiretest"
	"github.com/amikai/antlion/wiretest/pcapng"
)

const defaultMaxPCAPNGBytes = 4 << 20

// WithPCAPNG writes the captured [wiretest.Net] packet trace to path on any
// failing iteration, and on every iteration in replay mode ([Replay],
// [WithReplay], [WithReplayPlan], or [ReplayEnvVar]) even when the replay
// passes. Passing iterations during full exploration do not write to disk.
//
// Relative paths are resolved against the caller's working directory before
// scenarios run, so scenario [T.Chdir] calls cannot redirect or delete output.
// When multiple bound networks produce captures in one iteration, the primary
// capture uses path and additional captures use "<stem>-1<ext>", "<stem>-2<ext>",
// and so on (reported in [Failure.PCAPNGs] and [Report.PCAPNGs]).
// When [WithKeepGoing] records multiple failing iterations, the first failure
// writes to path and later failures write to "<stem>-run-<idx><ext>".
// It panics if path is empty.
func WithPCAPNG(path string) Option {
	if path == "" {
		panic("explore: empty WithPCAPNG path")
	}
	return Option{apply: func(c *config) {
		c.pcapngPath = path
	}}
}

type pcapngCapture struct {
	mu       lock.Mutex
	buf      bytes.Buffer
	pw       *pcapng.Writer
	maxBytes int
	count    uint64
	capped   bool
}

var _ wiretest.Observer = (*pcapngCapture)(nil)

func newPCAPNGCapture(maxBytes int) *pcapngCapture {
	c := &pcapngCapture{maxBytes: maxBytes}
	c.pw = pcapng.NewWriter(&c.buf)
	return c
}

func (c *pcapngCapture) OnEvent(ev wiretest.TraceEvent, payload []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.capped {
		return
	}
	if c.buf.Len() == 0 {
		if err := c.pw.Flush(); err != nil {
			return
		}
		if c.buf.Len() > c.maxBytes {
			c.buf.Reset()
			c.capped = true
			return
		}
	}
	prevLen := c.buf.Len()
	prevCount := c.pw.Count()
	c.pw.OnEvent(ev, payload)
	if c.pw.Count() == prevCount {
		return
	}
	if err := c.pw.Flush(); err != nil {
		c.buf.Truncate(prevLen)
		return
	}
	if c.buf.Len() > c.maxBytes {
		c.buf.Truncate(prevLen)
		c.capped = true
		return
	}
	c.count++
}

func (c *pcapngCapture) snapshot() (data []byte, count uint64, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.capped && c.buf.Len() == 0 {
		if err := c.pw.Flush(); err != nil {
			return nil, 0, err
		}
		if c.buf.Len() > c.maxBytes {
			c.buf.Reset()
			return nil, 0, nil
		}
	}
	if c.buf.Len() == 0 {
		return nil, c.count, nil
	}
	out := make([]byte, c.buf.Len())
	copy(out, c.buf.Bytes())
	return out, c.count, nil
}

func (x *T) attachPCAPNG(vnet *wiretest.Net) {
	cap := newPCAPNGCapture(defaultMaxPCAPNGBytes)
	x.iter.netMu.Lock()
	x.iter.captures = append(x.iter.captures, cap)
	x.iter.netMu.Unlock()

	remove := vnet.AddObserver(cap)
	x.Cleanup(remove)
}

type pcapngWriteResult struct {
	paths []string
	temp  bool
	err   error
}

func (s *iterState) flushPCAPNG(
	cfg *config,
	hostGuard *hostStateGuard,
	failed bool,
	isReplay bool,
) pcapngWriteResult {
	explicit := cfg.pcapngPath != ""
	if !failed && !(isReplay && explicit) {
		return pcapngWriteResult{}
	}

	s.netMu.Lock()
	caps := make([]*pcapngCapture, len(s.captures))
	copy(caps, s.captures)
	s.netMu.Unlock()

	if len(caps) == 0 {
		return pcapngWriteResult{}
	}

	type encoded struct {
		data  []byte
		count uint64
	}
	var active []encoded
	var fallback *encoded
	var firstErr error
	for _, c := range caps {
		data, count, err := c.snapshot()
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if len(data) == 0 {
			continue
		}
		enc := encoded{data: data, count: count}
		if count > 0 {
			active = append(active, enc)
		} else if fallback == nil {
			fallback = &enc
		}
	}
	selected := active
	if len(selected) == 0 && fallback != nil {
		selected = []encoded{*fallback}
	}
	if len(selected) == 0 {
		return pcapngWriteResult{err: firstErr}
	}

	if explicit {
		hostGuard.mu.Lock()
		writeIdx := hostGuard.pcapngWrites
		hostGuard.pcapngWrites++
		hostGuard.mu.Unlock()

		baseTarget := cfg.pcapngPath
		if writeIdx > 0 {
			baseTarget = suffixPath(baseTarget, fmt.Sprintf("-run-%d", s.runIdx))
		}

		paths := make([]string, 0, len(selected))
		for i, enc := range selected {
			target := baseTarget
			if i > 0 {
				target = suffixPath(baseTarget, fmt.Sprintf("-%d", i))
			}
			if err := writePCAPNGFile(target, enc.data); err != nil {
				return pcapngWriteResult{paths: paths, err: err}
			}
			paths = append(paths, target)
		}
		return pcapngWriteResult{paths: paths}
	}

	dir, isTemp, _, err := hostGuard.ensureArtifactDir(s, false)
	if err != nil {
		return pcapngWriteResult{}
	}

	paths := make([]string, 0, len(selected))
	for i, enc := range selected {
		name := "failure.pcapng"
		if i > 0 {
			name = fmt.Sprintf("failure-%d.pcapng", i)
		}
		target := filepath.Join(dir, name)
		if err := writePCAPNGFile(target, enc.data); err != nil {
			return pcapngWriteResult{paths: paths, temp: isTemp}
		}
		paths = append(paths, target)
	}
	return pcapngWriteResult{paths: paths, temp: isTemp}
}

func suffixPath(path, suffix string) string {
	ext := filepath.Ext(path)
	stem := strings.TrimSuffix(path, ext)
	return stem + suffix + ext
}

func writePCAPNGFile(path string, data []byte) error {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	return os.WriteFile(path, data, 0o644)
}

func firstPCAPNGPath(paths []string) string {
	if len(paths) == 0 {
		return ""
	}
	return paths[0]
}

func applyPCAPNGCapture(
	iter *iterState,
	cfg *config,
	hostGuard *hostStateGuard,
	res *iterResult,
	isReplay bool,
) {
	failed := len(res.failures) > 0 || (isReplay && !res.skipped && len(res.unfired) > 0)
	wr := iter.flushPCAPNG(cfg, hostGuard, failed, isReplay)
	if len(wr.paths) > 0 {
		res.pcapngPaths = wr.paths
		res.pcapngTemp = wr.temp
		for i := range res.failures {
			res.failures[i].PCAPNG = wr.paths[0]
			res.failures[i].PCAPNGs = slices.Clone(wr.paths)
			res.failures[i].pcapngTemp = wr.temp
		}
	}
	if wr.err != nil {
		res.pcapngErr = wr.err
	}
}
