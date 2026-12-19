package aggregator

import "time"

// timeWindow tracks sorted event timestamps for a single source.
type timeWindow struct {
	timestamps []time.Time
}

// add inserts ts while keeping timestamps sorted in ascending order.
func (w *timeWindow) add(ts time.Time) {
	n := len(w.timestamps)

	// Fast path: in-order event.
	if n == 0 || !ts.Before(w.timestamps[n-1]) {
		w.timestamps = append(w.timestamps, ts)
		return
	}

	// Out-of-order event: shift larger timestamps right to insert ts in place.
	w.timestamps = append(w.timestamps, time.Time{})
	i := n - 1
	for i >= 0 && w.timestamps[i].After(ts) {
		w.timestamps[i+1] = w.timestamps[i]
		i--
	}
	w.timestamps[i+1] = ts
}

// prune drops timestamps older than (latest - windowDuration).
func (w *timeWindow) prune(windowDuration time.Duration) {
	if len(w.timestamps) == 0 {
		return
	}

	latest := w.timestamps[len(w.timestamps)-1]
	cutoff := latest.Add(-windowDuration)

	firstValid := 0
	for firstValid < len(w.timestamps) && w.timestamps[firstValid].Before(cutoff) {
		firstValid++
	}

	if firstValid == 0 {
		return
	}

	// Copy into a new slice so the old backing array can be garbage collected.
	remaining := make([]time.Time, len(w.timestamps)-firstValid)
	copy(remaining, w.timestamps[firstValid:])
	w.timestamps = remaining
}

func (w *timeWindow) count() int {
	return len(w.timestamps)
}

func (w *timeWindow) latest() time.Time {
	return w.timestamps[len(w.timestamps)-1]
}