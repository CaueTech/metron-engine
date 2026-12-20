package validator

import (
	"sync"

	"github.com/google/uuid"
)

// slidingManager performs bounded-memory event ID deduplication using a fixed-size
// ring buffer paired with a hash set for O(1) lookups and zero steady-state slice allocations.
type slidingManager struct {
	mu       sync.Mutex
	capacity int
	seen     map[uuid.UUID]struct{}
	ring     []uuid.UUID
	head     int // next write slot; also points to the oldest ID once count == capacity
	count    int
}

/*
WindowManager.seen field is expected to only store the uuid.UUID, so that we can do a direct search,
but to not waste memory with a value for each field, we use struct{} so that it takes no memory for it.
*/
func newSlidingManager(capacity int) *slidingManager {
	if capacity <= 0 {
		capacity = 1
	}
	return &slidingManager{
		seen:     make(map[uuid.UUID]struct{}, capacity),
		capacity: capacity,
		ring:     make([]uuid.UUID, capacity),
	}
}

func (s *slidingManager) check(id uuid.UUID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.seen[id]; exists {
		return false
	}

	if s.count == s.capacity {
		oldest := s.ring[s.head]
		delete(s.seen, oldest)
	} else {
		s.count++
	}

	s.ring[s.head] = id
	s.head = (s.head + 1) % s.capacity
	s.seen[id] = struct{}{}

	return true
}
