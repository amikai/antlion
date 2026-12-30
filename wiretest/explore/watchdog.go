package explore

import (
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/amikai/testkit/internal/lock"
)

type stallNotification struct {
	fail   Failure
	cbDone <-chan struct{}
}

type watchdog struct {
	timeout     time.Duration
	progressSeq atomic.Uint64

	mu            lock.Mutex
	active        bool
	fired         bool
	runIdx        int
	plan          Plan
	bubbleTag     string
	iter          *iterState
	globalOnStall []func()

	wakeCh  chan struct{}
	stopCh  chan struct{}
	doneCh  chan struct{}
	stallCh chan stallNotification
}

func newWatchdog(timeout time.Duration, globalOnStall []func()) *watchdog {
	w := &watchdog{
		timeout:       timeout,
		globalOnStall: slices.Clone(globalOnStall),
		wakeCh:        make(chan struct{}, 1),
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
		stallCh:       make(chan stallNotification, 1),
	}
	go w.loop()
	return w
}

func (w *watchdog) arm(runIdx int, plan Plan, iter *iterState) {
	w.progressSeq.Add(1)
	w.mu.Lock()
	w.active = true
	w.fired = false
	w.runIdx = runIdx
	w.plan = plan
	w.bubbleTag = ""
	w.iter = iter
	select {
	case <-w.stallCh:
	default:
	}
	w.mu.Unlock()

	select {
	case w.wakeCh <- struct{}{}:
	default:
	}
}

func (w *watchdog) setBubbleTag(tag string) {
	if tag == "" {
		return
	}
	w.mu.Lock()
	w.bubbleTag = tag
	w.mu.Unlock()
}

func (w *watchdog) currentTag() string {
	w.mu.Lock()
	tag := w.bubbleTag
	w.mu.Unlock()
	return tag
}

func (w *watchdog) disarm() {
	w.mu.Lock()
	w.active = false
	w.iter = nil
	w.mu.Unlock()

	select {
	case w.wakeCh <- struct{}{}:
	default:
	}
}

func (w *watchdog) stop() {
	close(w.stopCh)
	<-w.doneCh
}

func (w *watchdog) loop() {
	defer close(w.doneCh)

	poll := min(max(w.timeout/4, time.Millisecond), 25*time.Millisecond)
	timer := time.NewTimer(poll)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timerRunning := false

	stopTimer := func() {
		if timerRunning {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timerRunning = false
		}
	}

	resetTimer := func(d time.Duration) {
		stopTimer()
		timer.Reset(max(d, time.Millisecond))
		timerRunning = true
	}

	defer stopTimer()

	var (
		wasActive   bool
		trackedIter *iterState
		lastSeq     uint64
		lastAdvance time.Time
	)

	for {
		w.mu.Lock()
		active := w.active
		fired := w.fired
		runIdx := w.runIdx
		plan := w.plan
		bubbleTag := w.bubbleTag
		iter := w.iter
		w.mu.Unlock()

		if !active || fired || iter == nil {
			wasActive = false
			trackedIter = nil
			stopTimer()
			select {
			case <-w.stopCh:
				return
			case <-w.wakeCh:
				continue
			}
		}

		seq := w.progressSeq.Load()
		now := time.Now()
		if !wasActive || iter != trackedIter || seq != lastSeq {
			wasActive = true
			trackedIter = iter
			lastSeq = seq
			lastAdvance = now
			resetTimer(min(poll, w.timeout))
		} else if elapsed := now.Sub(lastAdvance); elapsed >= w.timeout {
			w.mu.Lock()
			stillCurrent := w.active && !w.fired && w.iter == iter
			if stillCurrent {
				w.fired = true
				bubbleTag = w.bubbleTag
			}
			w.mu.Unlock()

			if stillCurrent {
				rawStacks := captureAllStacks()
				formattedStacks := formatStallStacks(rawStacks, bubbleTag)
				msg := fmt.Sprintf(
					"iteration stalled with no progress for %s real wall-clock time (%s)",
					elapsed.Round(time.Millisecond),
					w.timeout,
				)
				cbDone := make(chan struct{})
				fail, iterOnStall := iter.recordStall(runIdx, plan, msg, formattedStacks, cbDone)

				globalHooks := w.globalOnStall
				go func() {
					defer close(cbDone)
					for _, fn := range globalHooks {
						fn()
					}
					for _, fn := range iterOnStall {
						fn()
					}
				}()

				select {
				case w.stallCh <- stallNotification{fail: fail, cbDone: cbDone}:
				default:
				}
			}
			stopTimer()
		} else {
			resetTimer(min(poll, w.timeout-elapsed))
		}

		select {
		case <-w.stopCh:
			return
		case <-w.wakeCh:
		case <-timer.C:
			timerRunning = false
		}
	}
}

func currentBubbleTag() string {
	var buf [256]byte
	n := runtime.Stack(buf[:], false)
	header, _, _ := strings.Cut(string(buf[:n]), "\n")
	return parseBubbleTag(header)
}

func parseBubbleTag(header string) string {
	const needle = "synctest bubble "
	idx := strings.Index(header, needle)
	if idx < 0 {
		return ""
	}
	rest := header[idx:]
	end := strings.IndexAny(rest, ",]:")
	if end < 0 {
		return strings.TrimSpace(rest)
	}
	return strings.TrimSpace(rest[:end])
}

func captureAllStacks() string {
	buf := make([]byte, 64<<10)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return string(buf[:n])
		}
		buf = make([]byte, len(buf)*2)
	}
}

func formatStallStacks(allStacks, bubbleTag string) string {
	var nonDurable []string
	var durable []string
	var fallback []string

	for raw := range strings.SplitSeq(allStacks, "\n\n") {
		block := strings.TrimSpace(raw)
		if block == "" {
			continue
		}
		header, _, _ := strings.Cut(block, "\n")

		if bubbleTag != "" {
			if !headerHasBubbleTag(header, bubbleTag) {
				continue
			}
			if strings.Contains(header, "(durable)") {
				durable = append(durable, block)
			} else {
				nonDurable = append(nonDurable, block)
			}
			continue
		}

		if strings.Contains(header, "synctest bubble ") {
			if strings.Contains(header, "(durable)") {
				durable = append(durable, block)
			} else {
				nonDurable = append(nonDurable, block)
			}
			continue
		}

		if !strings.Contains(block, "explore.(*watchdog).loop") &&
			!strings.Contains(block, "explore.captureAllStacks") {
			fallback = append(fallback, block)
		}
	}

	var b strings.Builder
	if len(nonDurable) > 0 {
		b.WriteString("stalled non-durable bubble goroutines (clock blockers):\n")
		b.WriteString(strings.Join(nonDurable, "\n\n"))
	}
	if len(durable) > 0 {
		if b.Len() > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString("durably blocked bubble goroutines:\n")
		b.WriteString(strings.Join(durable, "\n\n"))
	}
	if b.Len() == 0 && len(fallback) > 0 {
		b.WriteString(strings.Join(fallback, "\n\n"))
	}
	return b.String()
}

func headerHasBubbleTag(header, bubbleTag string) bool {
	return parseBubbleTag(header) == bubbleTag
}
