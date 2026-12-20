package aggregator

import (
	"sync"
	"testing"
	"time"

	"github.com/CaueTech/metron-engine/internal/domain"
	"github.com/google/uuid"
)

func newTestEvent(sourceID uuid.UUID, ts time.Time) *domain.Event {
	return domain.NewEvent(uuid.New(), sourceID, domain.EventTypeOverheat, ts)
}

func TestAggregator_Process_NilEvent(t *testing.T) {
	agg := NewAggregator(time.Minute, 3)

	if alert := agg.Process(nil); alert != nil {
		t.Fatalf("expected nil alert for nil event, got %+v", alert)
	}
	if len(agg.windows) != 0 {
		t.Errorf("expected empty windows map, got %d entries", len(agg.windows))
	}
}

func TestAggregator_Process_EmitsAlertAtThresholdAndResets(t *testing.T) {
	agg := NewAggregator(time.Minute, 3)
	sourceID := uuid.New()
	base := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)

	if alert := agg.Process(newTestEvent(sourceID, base)); alert != nil {
		t.Fatalf("expected no alert on event 1, got %+v", alert)
	}
	if alert := agg.Process(newTestEvent(sourceID, base.Add(10*time.Second))); alert != nil {
		t.Fatalf("expected no alert on event 2, got %+v", alert)
	}

	t3 := base.Add(20 * time.Second)
	alert := agg.Process(newTestEvent(sourceID, t3))
	if alert == nil {
		t.Fatal("expected alert on event 3, got nil")
	}
	if alert.ID() == uuid.Nil {
		t.Error("expected non-nil alert ID")
	}
	if alert.SourceID() != sourceID {
		t.Errorf("SourceID mismatch: got %v, want %v", alert.SourceID(), sourceID)
	}
	if !alert.Timestamp().Equal(t3) {
		t.Errorf("Timestamp mismatch: got %v, want %v", alert.Timestamp(), t3)
	}

	// Window must be reset after alerting to avoid alert storms.
	if _, exists := agg.windows[sourceID]; exists {
		t.Error("expected sourceID window to be deleted after alert")
	}
	if next := agg.Process(newTestEvent(sourceID, base.Add(21*time.Second))); next != nil {
		t.Fatalf("expected no alert immediately after reset, got %+v", next)
	}
}

func TestAggregator_Process_PrunesExpiredEvents(t *testing.T) {
	agg := NewAggregator(time.Minute, 3)
	sourceID := uuid.New()
	base := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)

	agg.Process(newTestEvent(sourceID, base))
	agg.Process(newTestEvent(sourceID, base.Add(10*time.Second)))

	// Jump ahead by 2 minutes: previous two events expire.
	t3 := base.Add(2 * time.Minute)
	if alert := agg.Process(newTestEvent(sourceID, t3)); alert != nil {
		t.Fatalf("expected no alert after old events expired, got %+v", alert)
	}
	if got := agg.windows[sourceID].count(); got != 1 {
		t.Fatalf("expected 1 remaining timestamp after prune, got %d", got)
	}

	// Two more events within the new window (including exact boundary) should trigger an alert.
	if alert := agg.Process(newTestEvent(sourceID, t3.Add(30*time.Second))); alert != nil {
		t.Fatalf("expected no alert on second event in new window, got %+v", alert)
	}
	if alert := agg.Process(newTestEvent(sourceID, t3.Add(time.Minute))); alert == nil {
		t.Fatal("expected alert on exact window boundary, got nil")
	}
}

func TestAggregator_Process_OutOfOrderEvents(t *testing.T) {
	agg := NewAggregator(time.Minute, 3)
	sourceID := uuid.New()
	base := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)

	latest := base.Add(30 * time.Second)

	// Newest event arrives first.
	if alert := agg.Process(newTestEvent(sourceID, latest)); alert != nil {
		t.Fatalf("expected no alert on event 1, got %+v", alert)
	}

	// Very old delayed event should be pruned immediately and not count.
	if alert := agg.Process(newTestEvent(sourceID, base.Add(-5*time.Minute))); alert != nil {
		t.Fatalf("expected no alert on expired out-of-order event, got %+v", alert)
	}
	if got := agg.windows[sourceID].count(); got != 1 {
		t.Fatalf("expected expired out-of-order event to be pruned, got count %d", got)
	}

	// Two valid out-of-order events within the window should trigger alert with the latest event-time.
	if alert := agg.Process(newTestEvent(sourceID, base.Add(10*time.Second))); alert != nil {
		t.Fatalf("expected no alert on event 2, got %+v", alert)
	}
	alert := agg.Process(newTestEvent(sourceID, base.Add(20*time.Second)))
	if alert == nil {
		t.Fatal("expected alert on 3rd valid event, got nil")
	}
	if !alert.Timestamp().Equal(latest) {
		t.Errorf("expected alert timestamp to match latest event-time %v, got %v", latest, alert.Timestamp())
	}
}

func TestAggregator_Process_IsolatesBySourceID(t *testing.T) {
	agg := NewAggregator(time.Minute, 3)
	sourceA := uuid.New()
	sourceB := uuid.New()
	base := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)

	agg.Process(newTestEvent(sourceA, base))
	agg.Process(newTestEvent(sourceB, base.Add(1*time.Second)))
	agg.Process(newTestEvent(sourceA, base.Add(2*time.Second)))
	agg.Process(newTestEvent(sourceB, base.Add(3*time.Second)))

	// Third event for sourceA triggers alert for sourceA only.
	alert := agg.Process(newTestEvent(sourceA, base.Add(4*time.Second)))
	if alert == nil || alert.SourceID() != sourceA {
		t.Fatalf("expected alert for sourceA, got %+v", alert)
	}

	// sourceB must remain untouched with 2 events.
	winB, exists := agg.windows[sourceB]
	if !exists || winB.count() != 2 {
		t.Fatalf("expected sourceB window to remain with 2 events, exists=%v", exists)
	}
}

func TestAggregator_EvictInactive(t *testing.T) {
	agg := NewAggregator(time.Minute, 5)
	idleSource := uuid.New()
	activeSource := uuid.New()
	base := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)

	agg.Process(newTestEvent(idleSource, base))
	agg.Process(newTestEvent(activeSource, base.Add(50*time.Second)))

	// At base + 1m10s, cutoff is base + 10s: idleSource expired, activeSource is still valid.
	agg.EvictInactive(base.Add(70 * time.Second))

	if _, exists := agg.windows[idleSource]; exists {
		t.Error("expected idleSource to be evicted")
	}
	if _, exists := agg.windows[activeSource]; !exists {
		t.Error("expected activeSource to remain in windows map")
	}
}

func TestAggregator_ConcurrentSafety(t *testing.T) {
	agg := NewAggregator(time.Minute, 10)
	sources := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
	base := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				src := sources[(worker+i)%len(sources)]
				agg.Process(newTestEvent(src, base.Add(time.Duration(i)*time.Second)))
				if i%10 == 0 {
					agg.EvictInactive(base.Add(time.Duration(i) * time.Second))
				}
			}
		}(g)
	}
	wg.Wait()
}
