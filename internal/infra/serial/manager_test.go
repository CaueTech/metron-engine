package serial_test

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/CaueTech/metron-engine/internal/domain"
	"github.com/CaueTech/metron-engine/internal/infra/serial"
	"github.com/google/uuid"
)

func Test_Event_Serialize_Deserialize_Roundtrip(t *testing.T) {
	id := uuid.New()
	sourceID := uuid.New()
	eventType := domain.EventTypeVoltageDrop
	// Protobuf timestamp is stored in milliseconds, so truncate to milliseconds
	timestamp := time.Now().UTC().Truncate(time.Millisecond)

	original := domain.NewEvent(id, sourceID, eventType, timestamp)

	payload, err := serial.SerializeEvent(original)
	if err != nil {
		t.Fatalf("Serialize failed: %v", err)
	}
	if len(payload) == 0 {
		t.Fatal("Serialize produced empty payload")
	}

	restored, err := serial.DeserializeEvent(payload)
	if err != nil {
		t.Fatalf("Deserialize failed: %v", err)
	}

	if restored.ID() != original.ID() {
		t.Errorf("ID mismatch: got %v, want %v", restored.ID(), original.ID())
	}
	if restored.SourceID() != original.SourceID() {
		t.Errorf("SourceID mismatch: got %v, want %v", restored.SourceID(), original.SourceID())
	}
	if restored.Type() != original.Type() {
		t.Errorf("EventType mismatch: got %v, want %v", restored.Type(), original.Type())
	}
	if !restored.Timestamp().Equal(original.Timestamp()) {
		t.Errorf("Timestamp mismatch: got %v, want %v", restored.Timestamp(), original.Timestamp())
	}
}

func Test_Event_Serialize_Nil(t *testing.T) {
	_, err := serial.SerializeEvent(nil)
	if err == nil {
		t.Fatal("expected error when serializing nil event, got nil")
	}
	if err != serial.ErrNullEvent {
		t.Errorf("expected ErrNullEvent, got: %v", err)
	}
}

func Test_Event_Deserialize_Nil(t *testing.T) {
	_, err := serial.DeserializeEvent(nil)
	if err == nil {
		t.Fatal("expected error when deserializing nil payload, got nil")
	}
	if err != serial.ErrNullPayload {
		t.Errorf("expected ErrNullPayload, got: %v", err)
	}
}

func Test_Event_Deserialize_CorruptedBytes(t *testing.T) {
	corrupted := []byte{0xFF, 0xFE, 0xFD, 0x00, 0x12}
	_, err := serial.DeserializeEvent(corrupted)
	if err == nil {
		t.Fatal("expected error when deserializing corrupted bytes, got nil")
	}
}

func Test_Event_Serialize_CheckNonEmptyPayload(t *testing.T) {
	event := domain.NewEvent(uuid.New(), uuid.New(), domain.EventTypeOverheat, time.Now().UTC())
	payload1, err1 := serial.SerializeEvent(event)
	payload2, err2 := serial.SerializeEvent(event)

	if err1 != nil || err2 != nil {
		t.Fatalf("unexpected serialization error: %v, %v", err1, err2)
	}

	if !bytes.Equal(payload1, payload2) {
		t.Error("deterministic serialization expected for the same event")
	}
}

func Test_Alert_Serialize_Deserialize_Roundtrip(t *testing.T) {
	id := uuid.New()
	sourceID := uuid.New()
	// Protobuf timestamp is stored in milliseconds, so truncate to milliseconds
	timestamp := time.Now().UTC().Truncate(time.Millisecond)

	original := domain.NewAlert(id, sourceID, timestamp)

	payload, err := serial.SerializeAlert(original)
	if err != nil {
		t.Fatalf("SerializeAlert failed: %v", err)
	}
	if len(payload) == 0 {
		t.Fatal("SerializeAlert produced empty payload")
	}

	restored, err := serial.DeserializeAlert(payload)
	if err != nil {
		t.Fatalf("DeserializeAlert failed: %v", err)
	}

	if restored.ID() != original.ID() {
		t.Errorf("ID mismatch: got %v, want %v", restored.ID(), original.ID())
	}
	if restored.SourceID() != original.SourceID() {
		t.Errorf("SourceID mismatch: got %v, want %v", restored.SourceID(), original.SourceID())
	}
	if !restored.Timestamp().Equal(original.Timestamp()) {
		t.Errorf("Timestamp mismatch: got %v, want %v", restored.Timestamp(), original.Timestamp())
	}
}

func Test_Alert_Serialize_Nil(t *testing.T) {
	_, err := serial.SerializeAlert(nil)
	if err == nil {
		t.Fatal("expected error when serializing nil alert, got nil")
	}
	if err != serial.ErrNullAlert {
		t.Errorf("expected ErrNullAlert, got: %v", err)
	}
}

func Test_Alert_Deserialize_NilPayload(t *testing.T) {
	_, err := serial.DeserializeAlert(nil)
	if err == nil {
		t.Fatal("expected error when deserializing nil payload, got nil")
	}
	if err != serial.ErrNullPayload {
		t.Errorf("expected ErrNullPayload, got: %v", err)
	}
}

func Test_Alert_Deserialize_CorruptedBytes(t *testing.T) {
	corrupted := []byte{0xFF, 0xFE, 0xFD, 0x00, 0x12}
	_, err := serial.DeserializeAlert(corrupted)
	if err == nil {
		t.Fatal("expected error when deserializing corrupted bytes, got nil")
	}
	if !errors.Is(err, serial.ErrUnmarshal) {
		t.Errorf("expected ErrUnmarshal, got: %v", err)
	}
}

func Test_Alert_Serialize_DeterministicPayload(t *testing.T) {
	alert := domain.NewAlert(uuid.New(), uuid.New(), time.Now().UTC())
	payload1, err1 := serial.SerializeAlert(alert)
	payload2, err2 := serial.SerializeAlert(alert)

	if err1 != nil || err2 != nil {
		t.Fatalf("unexpected serialization error: %v, %v", err1, err2)
	}

	if !bytes.Equal(payload1, payload2) {
		t.Error("deterministic serialization expected for the same alert")
	}
}
