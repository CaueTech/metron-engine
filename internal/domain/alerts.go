package domain

import (
	"time"

	"github.com/google/uuid"
)

type Alert struct{
	id uuid.UUID
	sourceID uuid.UUID
	timestamp time.Time
}

// New Alert instance with internal fields
func NewAlert(id uuid.UUID, sourceID uuid.UUID, timestamp time.Time) *Alert{
	return &Alert{
		id: id,
		sourceID: sourceID,
		timestamp: timestamp,
	}
}

// Exported getters to keep private fields
func(a *Alert) ID() uuid.UUID			{ return a.id }
func(a *Alert) Timestamp() time.Time 	{ return a.timestamp }
func(a *Alert) SourceID() uuid.UUID		{ return a.sourceID }