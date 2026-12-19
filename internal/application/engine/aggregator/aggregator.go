package aggregator

import (
	"sync"
	"time"

	"github.com/CaueTech/metron-engine/internal/domain"
	"github.com/google/uuid"
)

// Aggregator tracks validated events per sourceID over a sliding event-time window
// and emits an Alert when a source reaches the configured threshold.
type Aggregator struct {
	mu             sync.Mutex
	windowDuration time.Duration
	threshold      int
	windows        map[uuid.UUID]*timeWindow
}

// NewAggregator creates an Aggregator with the given sliding window duration and alert threshold.
func NewAggregator(windowDuration time.Duration, threshold int) *Aggregator {
	return &Aggregator{
		windowDuration: windowDuration,
		threshold:      threshold,
		windows:        make(map[uuid.UUID]*timeWindow),
	}
}

// Process records a validated event for its sourceID and returns an Alert if the
// threshold is reached within windowDuration. Upon alerting, the source's window is reset.
func (a *Aggregator) Process(event *domain.Event) *domain.Alert {
	if event == nil {
		return nil
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	sourceID := event.SourceID()

	win, exists := a.windows[sourceID]
	if !exists {
		win = &timeWindow{}
		a.windows[sourceID] = win
	}

	win.add(event.Timestamp())
	win.prune(a.windowDuration)

	if win.count() >= a.threshold {
		alertTime := win.latest()
		// Reset the window by deleting the key to prevent alert storms and reclaim memory.
		delete(a.windows, sourceID)
		return domain.NewAlert(uuid.New(), sourceID, alertTime)
	}

	return nil
}

// EvictInactive removes sourceID entries whose most recent timestamp is older than
// (now - windowDuration), preventing unbounded map growth from idle sources.
func (a *Aggregator) EvictInactive(now time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()

	cutoff := now.Add(-a.windowDuration)
	for sourceID, win := range a.windows {
		if win.count() == 0 || win.latest().Before(cutoff) {
			delete(a.windows, sourceID)
		}
	}
}
