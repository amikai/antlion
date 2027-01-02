package explore

import (
	"fmt"

	"github.com/amikai/antlion/internal/lock"
)

// WatermarkDirection specifies whether a numeric guidance metric seeks higher
// or lower values.
type WatermarkDirection uint8

const (
	// WatermarkMaximize tracks the highest observed value for a metric.
	WatermarkMaximize WatermarkDirection = iota + 1
	// WatermarkMinimize tracks the lowest observed value for a metric.
	WatermarkMinimize
)

// String returns "maximize", "minimize", or a fallback label for unknown values.
func (d WatermarkDirection) String() string {
	switch d {
	case WatermarkMaximize:
		return "maximize"
	case WatermarkMinimize:
		return "minimize"
	default:
		return fmt.Sprintf("WatermarkDirection(%d)", uint8(d))
	}
}

// Watermark summarizes observations of a named numeric guidance metric.
type Watermark struct {
	// Direction specifies whether Best tracks the maximum or minimum value.
	Direction WatermarkDirection
	// Best is the best observed value across the recorded observations.
	Best int64
	// Hits is the total number of recorded observations.
	Hits int
}

type watermarkDirs struct {
	mu   lock.Mutex
	dirs map[string]WatermarkDirection
}

func newWatermarkDirs() *watermarkDirs {
	return &watermarkDirs{dirs: make(map[string]WatermarkDirection)}
}

// check registers name with dir or returns an error message if name was already
// registered with a different direction in the same Check call.
func (w *watermarkDirs) check(name string, dir WatermarkDirection) string {
	w.mu.Lock()
	defer w.mu.Unlock()
	if prev, ok := w.dirs[name]; ok && prev != dir {
		return fmt.Sprintf("explore: watermark %q registered as %s, cannot reuse as %s", name, prev, dir)
	}
	w.dirs[name] = dir
	return ""
}

func isBetterWatermark(dir WatermarkDirection, cand, best int64) bool {
	if dir == WatermarkMinimize {
		return cand < best
	}
	return cand > best
}

func mergeWatermarks(dst, src map[string]Watermark) {
	for name, sw := range src {
		dw, ok := dst[name]
		if !ok {
			dst[name] = sw
			continue
		}
		if isBetterWatermark(sw.Direction, sw.Best, dw.Best) {
			dw.Best = sw.Best
		}
		dw.Hits += sw.Hits
		dst[name] = dw
	}
}
