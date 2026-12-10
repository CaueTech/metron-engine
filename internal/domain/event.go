package domain

import (
	"time"

	"github.com/google/uuid"
)

type EventType uint8

const (
	EventTypeUnknown EventType = iota
	EventTypeOverheat
	EventTypeMechanicalWarning
	EventTypeVoltageDrop
	MaxEventType
)

// IsValid validates if the EventyType is within the determined range define by the consts/iota (above in this module)

func (t EventType) IsValid() bool {
	return t > EventTypeUnknown && t < MaxEventType
}

type Event struct {
	id        uuid.UUID  // ID of the event
	sourceID  uuid.UUID  // ID of an abstract robot
	eventType EventType  // Discret typing
	timestamp time.Time  // When the event happened
}

// New Event instance with internal fields
func NewEvent(id uuid.UUID, sourceID uuid.UUID, eventType EventType, timestamp time.Time) *Event {
	return &Event{
		id:        id,
		sourceID:  sourceID,
		eventType: eventType,
		timestamp: timestamp,
	}
}

// Exported getters to keep private fields
func (e *Event) ID() uuid.UUID        { return e.id }
func (e *Event) SourceID() uuid.UUID  { return e.sourceID }
func (e *Event) Type() EventType      { return e.eventType }
func (e *Event) Timestamp() time.Time { return e.timestamp }