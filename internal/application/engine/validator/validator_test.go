package validator

import (
	"errors"
	"testing"
	"time"

	"github.com/CaueTech/metron-engine/internal/domain"
	"github.com/google/uuid"
)

func TestSlidingManager_Deduplication(t *testing.T) {
	sm := newSlidingManager(3)
	id1 := uuid.New()
	id2 := uuid.New()

	// First time seeing id1: must return true
	if !sm.check(id1) {
		t.Errorf("expected id1 to be new, got duplicate")
	}

	// Immediate duplicate: must return false
	if sm.check(id1) {
		t.Errorf("expected id1 to be detected as duplicate, got new")
	}

	// Another new ID: must return true
	if !sm.check(id2) {
		t.Errorf("expected id2 to be new, got duplicate")
	}
}

func TestSlidingManager_Eviction(t *testing.T) {
	capacity := 2
	sm := newSlidingManager(capacity)

	id1 := uuid.New()
	id2 := uuid.New()
	id3 := uuid.New()

	sm.check(id1) // queue: [id1]
	sm.check(id2) // queue: [id1, id2] - full

	// Adding id3 should evict the oldest (id1)
	sm.check(id3) // queue: [id2, id3]

	// id1 was evicted: checking it again should be allowed (returns true)
	if !sm.check(id1) {
		t.Errorf("expected evicted id1 to be treated as new, got rejected")
	}

	// Now id1 was re-added and evicted id2!
	// Re-checking id1 immediately must return false (duplicate)
	if sm.check(id1) {
		t.Errorf("expected id1 to be rejected as duplicate right after being added")
	}
}

func TestSlidingManager_RingBufferWraparound(t *testing.T) {
	const capacity = 4
	sm := newSlidingManager(capacity)

	ids := make([]uuid.UUID, 12)
	for i := range ids {
		ids[i] = uuid.New()
		if !sm.check(ids[i]) {
			t.Fatalf("expected unique id[%d] to be accepted", i)
		}
	}

	// Only the last `capacity` IDs must still be tracked in seen.
	if len(sm.seen) != capacity {
		t.Fatalf("expected seen size %d, got %d", capacity, len(sm.seen))
	}
	for i := 8; i < 12; i++ {
		if sm.check(ids[i]) {
			t.Errorf("expected recent id[%d] to be rejected as duplicate", i)
		}
	}
	// Earlier IDs must have been evicted across multiple wraparounds.
	if !sm.check(ids[0]) {
		t.Errorf("expected evicted id[0] to be accepted again")
	}
}

func TestValidatePayload_Rules(t *testing.T) {
	now := time.Now().UTC()
	validSourceID := uuid.New()
	validType := domain.EventTypeOverheat
	validTimestamp := now

	tests := []struct {
		name    string
		event   *domain.Event
		wantErr error
	}{
		{
			name:    "valid event",
			event:   domain.NewEvent(uuid.New(), validSourceID, validType, validTimestamp),
			wantErr: nil,
		},
		{
			name:    "nil event is rejected",
			event:   nil,
			wantErr: ErrNilEvent,
		},
		{
			name:    "nil sourceID is rejected",
			event:   domain.NewEvent(uuid.New(), uuid.Nil, validType, validTimestamp),
			wantErr: ErrInvalidSourceID,
		},
		{
			name:    "nil event ID is rejected",
			event:   domain.NewEvent(uuid.Nil, validSourceID, validType, validTimestamp),
			wantErr: ErrInvalidEventID,
		},
		{
			name:    "far future timestamp rejected",
			event:   domain.NewEvent(uuid.New(), validSourceID, validType, now.Add(2*time.Minute)),
			wantErr: ErrTimestampFuture,
		},
		{
			name:    "far past timestamp rejected",
			event:   domain.NewEvent(uuid.New(), validSourceID, validType, now.Add(-25*time.Hour)),
			wantErr: ErrTimestampPast,
		},
		{
			name:    "unknown event type rejected",
			event:   domain.NewEvent(uuid.New(), validSourceID, domain.EventTypeUnknown, validTimestamp),
			wantErr: ErrInvalidEventType,
		},
		{
			name:    "sentinel MaxEventType rejected",
			event:   domain.NewEvent(uuid.New(), validSourceID, domain.MaxEventType, validTimestamp),
			wantErr: ErrInvalidEventType,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			val := NewValidator(100)
			got := val.ValidatePayload(tt.event, now)
			if !errors.Is(got, tt.wantErr) {
				t.Errorf("ValidatePayload() = %v, want %v", got, tt.wantErr)
			}
		})
	}
}

func TestValidatePayload_StatefulDeduplication(t *testing.T) {
	now := time.Now().UTC()
	val := NewValidator(10)

	sharedID := uuid.New()
	event1 := domain.NewEvent(sharedID, uuid.New(), domain.EventTypeOverheat, now)
	event2 := domain.NewEvent(sharedID, uuid.New(), domain.EventTypeOverheat, now)

	// First occurrence must pass
	if err := val.ValidatePayload(event1, now); err != nil {
		t.Fatalf("first event with sharedID should be valid, got: %v", err)
	}

	// Reusing the same event ID on the same Validator instance must be rejected as duplicate
	if err := val.ValidatePayload(event2, now); !errors.Is(err, ErrDuplicateEvent) {
		t.Fatalf("second event with duplicate ID should return ErrDuplicateEvent, got: %v", err)
	}
}

func BenchmarkSlidingManager_SteadyStateEviction(b *testing.B) {
	sm := newSlidingManager(1000)
	// Pre-fill window to capacity so every benchmark iteration triggers eviction.
	for i := 0; i < 1000; i++ {
		sm.check(uuid.New())
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sm.check(uuid.New())
	}
}