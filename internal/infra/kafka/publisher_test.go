package kafka

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/CaueTech/metron-engine/internal/domain"
	"github.com/CaueTech/metron-engine/internal/infra/serial"
	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

type fakeWriter struct {
	messages []kafka.Message
	writeErr error
	closeErr error
	closed   bool
}

func (f *fakeWriter) WriteMessages(ctx context.Context, msgs ...kafka.Message) error {
	if f.writeErr != nil {
		return f.writeErr
	}
	f.messages = append(f.messages, msgs...)
	return nil
}

func (f *fakeWriter) Close() error {
	f.closed = true
	return f.closeErr
}

func TestNewKafkaWriter_Configuration(t *testing.T) {
	brokers := []string{"localhost:9092", "localhost:9093"}
	topic := "alerts"

	writer := newKafkaWriter(brokers, topic, kafka.RequireAll)
	defer writer.Close()

	if writer.Topic != topic {
		t.Errorf("Topic mismatch: got %q, want %q", writer.Topic, topic)
	}
	if writer.RequiredAcks != kafka.RequireAll {
		t.Errorf("RequiredAcks mismatch: got %v, want %v", writer.RequiredAcks, kafka.RequireAll)
	}
	if writer.WriteTimeout != 10*time.Second {
		t.Errorf("WriteTimeout mismatch: got %v, want %v", writer.WriteTimeout, 10*time.Second)
	}
	if _, ok := writer.Balancer.(*kafka.Hash); !ok {
		t.Errorf("Balancer mismatch: expected *kafka.Hash, got %T", writer.Balancer)
	}
	if !writer.AllowAutoTopicCreation {
		t.Errorf("expected AllowAutoTopicCreation to be true")
	}
	if writer.BatchSize != 1 {
		t.Errorf("BatchSize mismatch: got %d, want 1", writer.BatchSize)
	}
}

func TestEventPublisher_Publish_Success(t *testing.T) {
	fake := &fakeWriter{}
	pub := &EventPublisher{basePublisher: &basePublisher{writer: fake}}

	timestamp := time.Now().UTC().Truncate(time.Millisecond)
	event := domain.NewEvent(uuid.New(), uuid.New(), domain.EventTypeOverheat, timestamp)

	if err := pub.Publish(context.Background(), event); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	if len(fake.messages) != 1 {
		t.Fatalf("expected 1 message written, got %d", len(fake.messages))
	}

	msg := fake.messages[0]
	if string(msg.Key) != event.SourceID().String() {
		t.Errorf("Key mismatch: got %q, want %q", string(msg.Key), event.SourceID().String())
	}

	restored, err := serial.DeserializeEvent(msg.Value)
	if err != nil {
		t.Fatalf("failed to deserialize written payload: %v", err)
	}
	if restored.ID() != event.ID() || restored.SourceID() != event.SourceID() || restored.Type() != event.Type() || !restored.Timestamp().Equal(event.Timestamp()) {
		t.Errorf("deserialized event does not match original")
	}
}

func TestEventPublisher_Publish_NilEvent(t *testing.T) {
	fake := &fakeWriter{}
	pub := &EventPublisher{basePublisher: &basePublisher{writer: fake}}

	err := pub.Publish(context.Background(), nil)
	if !errors.Is(err, serial.ErrNullEvent) {
		t.Fatalf("expected ErrNullEvent, got: %v", err)
	}
	if len(fake.messages) != 0 {
		t.Errorf("expected no messages written, got %d", len(fake.messages))
	}
}

func TestEventPublisher_Publish_WriteError(t *testing.T) {
	brokerErr := errors.New("broker unavailable")
	fake := &fakeWriter{writeErr: brokerErr}
	pub := &EventPublisher{basePublisher: &basePublisher{writer: fake}}

	event := domain.NewEvent(uuid.New(), uuid.New(), domain.EventTypeVoltageDrop, time.Now().UTC())
	err := pub.Publish(context.Background(), event)

	if !errors.Is(err, ErrWriterPublish) {
		t.Errorf("expected ErrWriterPublish, got: %v", err)
	}
	if !errors.Is(err, brokerErr) {
		t.Errorf("expected wrapped broker error, got: %v", err)
	}
}

func TestAlertPublisher_Publish_Success(t *testing.T) {
	fake := &fakeWriter{}
	pub := &AlertPublisher{basePublisher: &basePublisher{writer: fake}}

	timestamp := time.Now().UTC().Truncate(time.Millisecond)
	alert := domain.NewAlert(uuid.New(), uuid.New(), timestamp)

	if err := pub.Publish(context.Background(), alert); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	if len(fake.messages) != 1 {
		t.Fatalf("expected 1 message written, got %d", len(fake.messages))
	}

	msg := fake.messages[0]
	if string(msg.Key) != alert.SourceID().String() {
		t.Errorf("Key mismatch: got %q, want %q", string(msg.Key), alert.SourceID().String())
	}

	restored, err := serial.DeserializeAlert(msg.Value)
	if err != nil {
		t.Fatalf("failed to deserialize written payload: %v", err)
	}
	if restored.ID() != alert.ID() || restored.SourceID() != alert.SourceID() || !restored.Timestamp().Equal(alert.Timestamp()) {
		t.Errorf("deserialized alert does not match original")
	}
}

func TestAlertPublisher_Publish_NilAlert(t *testing.T) {
	fake := &fakeWriter{}
	pub := &AlertPublisher{basePublisher: &basePublisher{writer: fake}}

	err := pub.Publish(context.Background(), nil)
	if !errors.Is(err, serial.ErrNullAlert) {
		t.Fatalf("expected ErrNullAlert, got: %v", err)
	}
	if len(fake.messages) != 0 {
		t.Errorf("expected no messages written, got %d", len(fake.messages))
	}
}

func TestAlertPublisher_Publish_WriteError(t *testing.T) {
	brokerErr := errors.New("broker unavailable")
	fake := &fakeWriter{writeErr: brokerErr}
	pub := &AlertPublisher{basePublisher: &basePublisher{writer: fake}}

	alert := domain.NewAlert(uuid.New(), uuid.New(), time.Now().UTC())
	err := pub.Publish(context.Background(), alert)

	if !errors.Is(err, ErrWriterPublish) {
		t.Errorf("expected ErrWriterPublish, got: %v", err)
	}
	if !errors.Is(err, brokerErr) {
		t.Errorf("expected wrapped broker error, got: %v", err)
	}
}

func TestDLQPublisher_Publish_Success(t *testing.T) {
	fake := &fakeWriter{}
	pub := &DLQPublisher{basePublisher: &basePublisher{writer: fake}}

	rawPayload := []byte{0xDE, 0xAD, 0xBE, 0xEF}
	ts := time.Now().UTC().Truncate(time.Millisecond)
	dlq := &domain.DLQ{
		Deadletter: domain.Message{
			Payload:   rawPayload,
			Timestamp: ts,
		},
		Reason: "event timestamp exceeds future tolerance",
	}

	if err := pub.Publish(context.Background(), dlq); err != nil {
		t.Fatalf("Publish failed: %v", err)
	}

	if len(fake.messages) != 1 {
		t.Fatalf("expected 1 message written, got %d", len(fake.messages))
	}

	msg := fake.messages[0]
	if !bytes.Equal(msg.Value, rawPayload) {
		t.Errorf("Value mismatch: got %x, want %x", msg.Value, rawPayload)
	}
	if !msg.Time.Equal(ts) {
		t.Errorf("Time mismatch: got %v, want %v", msg.Time, ts)
	}
	if len(msg.Key) != 0 {
		t.Errorf("expected empty Key for DLQ message, got %q", string(msg.Key))
	}
	if len(msg.Headers) != 1 || msg.Headers[0].Key != "dlq-reason" || string(msg.Headers[0].Value) != dlq.Reason {
		t.Errorf("Headers mismatch: got %+v, want key=%q value=%q", msg.Headers, "dlq-reason", dlq.Reason)
	}
}

func TestDLQPublisher_Publish_NilDLQ(t *testing.T) {
	fake := &fakeWriter{}
	pub := &DLQPublisher{basePublisher: &basePublisher{writer: fake}}

	err := pub.Publish(context.Background(), nil)
	if !errors.Is(err, ErrNullDLQ) {
		t.Fatalf("expected ErrNullDLQ, got: %v", err)
	}
	if len(fake.messages) != 0 {
		t.Errorf("expected no messages written, got %d", len(fake.messages))
	}
}

func TestDLQPublisher_Publish_WriteError(t *testing.T) {
	brokerErr := errors.New("broker unavailable")
	fake := &fakeWriter{writeErr: brokerErr}
	pub := &DLQPublisher{basePublisher: &basePublisher{writer: fake}}

	dlq := &domain.DLQ{
		Deadletter: domain.Message{Payload: []byte("bad")},
		Reason:     "corrupted payload",
	}
	err := pub.Publish(context.Background(), dlq)

	if !errors.Is(err, ErrWriterPublish) {
		t.Errorf("expected ErrWriterPublish, got: %v", err)
	}
	if !errors.Is(err, brokerErr) {
		t.Errorf("expected wrapped broker error, got: %v", err)
	}
}

func TestPublisher_Close(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		fake := &fakeWriter{}
		pub := &EventPublisher{basePublisher: &basePublisher{writer: fake}}

		if err := pub.Close(); err != nil {
			t.Fatalf("unexpected Close error: %v", err)
		}
		if !fake.closed {
			t.Error("expected underlying writer to be closed")
		}
	})

	t.Run("error", func(t *testing.T) {
		closeErr := errors.New("close failure")
		fake := &fakeWriter{closeErr: closeErr}
		pub := &AlertPublisher{basePublisher: &basePublisher{writer: fake}}

		err := pub.Close()
		if !errors.Is(err, ErrWriterClose) {
			t.Errorf("expected ErrWriterClose, got: %v", err)
		}
		if !errors.Is(err, closeErr) {
			t.Errorf("expected wrapped close error, got: %v", err)
		}
	})
}
