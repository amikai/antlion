package explore

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
	if c.buf.Len() >= c.maxBytes {
		c.capped = true
		return
	}
	c.pw.OnEvent(ev, payload)
}

func (c *pcapngCapture) snapshot() (data []byte, count uint64, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	count = c.pw.Count()
	if err := c.pw.Flush(); err != nil {
		return nil, count, err
	}
	if c.buf.Len() == 0 {
		return nil, count, nil
	}
	out := make([]byte, c.buf.Len())
	copy(out, c.buf.Bytes())
	return out, count, nil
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
	path string
	temp bool
	err  error
}

func (s *iterState) flushPCAPNG(
	outerT *testing.T,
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
	var nonEmpty []encoded
	var firstErr error
	for _, c := range caps {
		data, count, err := c.snapshot()
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if count > 0 || (explicit && isReplay && len(caps) == 1) {
			nonEmpty = append(nonEmpty, encoded{data: data, count: count})
		}
	}
	if len(nonEmpty) == 0 {
		return pcapngWriteResult{err: firstErr}
	}

	if explicit {
		hostGuard.mu.Lock()
		writeIdx := hostGuard.pcapngWrites
		hostGuard.pcapngWrites++
		hostGuard.mu.Unlock()

		var primary string
		for i, enc := range nonEmpty {
			target := cfg.pcapngPath
			if writeIdx > 0 {
				target = suffixPath(target, fmt.Sprintf("-run-%d", s.runIdx))
			}
			if len(nonEmpty) > 1 {
				target = suffixPath(target, fmt.Sprintf("-%d", i))
			}
			if err := writePCAPNGFile(target, enc.data); err != nil {
				return pcapngWriteResult{err: err}
			}
			if i == 0 {
				primary = target
			}
		}
		return pcapngWriteResult{path: primary}
	}

	dir, isTemp, err := ensureFailureArtifactDir(outerT, s, hostGuard)
	if err != nil {
		return pcapngWriteResult{}
	}

	var primary string
	for i, enc := range nonEmpty {
		name := "failure.pcapng"
		if len(nonEmpty) > 1 {
			name = fmt.Sprintf("failure-%d.pcapng", i)
		}
		target := filepath.Join(dir, name)
		if err := writePCAPNGFile(target, enc.data); err != nil {
			return pcapngWriteResult{}
		}
		if i == 0 {
			primary = target
		}
	}
	return pcapngWriteResult{path: primary, temp: isTemp}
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

func ensureFailureArtifactDir(outerT *testing.T, iter *iterState, hostGuard *hostStateGuard) (dir string, isTemp bool, err error) {
	isTemp = !testingArtifactsEnabled()

	hostGuard.mu.Lock()
	defer hostGuard.mu.Unlock()

	iter.mu.Lock()
	cached := iter.artifactDir
	iter.mu.Unlock()
	if cached != "" {
		return cached, isTemp, nil
	}

	base := hostGuard.artifactBase
	if base == "" {
		if !isTemp {
			outerBase := outerT.ArtifactDir()
			checkBase, mkErr := os.MkdirTemp(outerBase, "explore-*")
			if mkErr != nil {
				return "", isTemp, mkErr
			}
			hostGuard.artifactBase = checkBase
			base = checkBase
		} else {
			checkBase, mkErr := os.MkdirTemp(os.Getenv("GOTMPDIR"), "wiretest-explore-artifact-*")
			if mkErr != nil {
				return "", isTemp, mkErr
			}
			outerT.Cleanup(func() { _ = os.RemoveAll(checkBase) })
			hostGuard.artifactBase = checkBase
			base = checkBase
		}
	}

	sub := filepath.Join(base, fmt.Sprintf("run-%d", iter.runIdx))
	if mkErr := os.MkdirAll(sub, 0o755); mkErr != nil {
		return "", isTemp, mkErr
	}
	iter.mu.Lock()
	iter.artifactDir = sub
	iter.mu.Unlock()
	return sub, isTemp, nil
}

func applyPCAPNGCapture(
	outerT *testing.T,
	iter *iterState,
	cfg *config,
	hostGuard *hostStateGuard,
	res *iterResult,
	isReplay bool,
) {
	failed := len(res.failures) > 0 || (isReplay && len(res.unfired) > 0)
	wr := iter.flushPCAPNG(outerT, cfg, hostGuard, failed, isReplay)
	if wr.err != nil {
		res.failures = append(res.failures, Failure{
			Kind:     FailureAssertion,
			RunIndex: iter.runIdx,
			Plan:     iter.plan,
			Message:  fmt.Sprintf("pcapng: %v", wr.err),
		})
		return
	}
	if wr.path != "" {
		res.pcapngPath = wr.path
		res.pcapngTemp = wr.temp
		for i := range res.failures {
			res.failures[i].PCAPNG = wr.path
			res.failures[i].pcapngTemp = wr.temp
		}
	}
}
