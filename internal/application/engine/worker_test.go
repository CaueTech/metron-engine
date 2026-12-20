package engine

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/CaueTech/metron-engine/internal/application/engine/aggregator"
	"github.com/CaueTech/metron-engine/internal/application/engine/validator"
	"github.com/CaueTech/metron-engine/internal/domain"
	"github.com/CaueTech/metron-engine/internal/infra/serial"
	"github.com/google/uuid"
)

type stubConsumer struct {
	messages []domain.Message
	consume  func(ctx context.Context, handler domain.MessageHandler) error
}

func (s *stubConsumer) Consume(ctx context.Context, handler domain.MessageHandler) error {
	if s.consume != nil {
		return s.consume(ctx, handler)
	}
	for _, msg := range s.messages {
		if err := handler(ctx, msg); err != nil {
			return err
		}
	}
	return nil
}

func (s *stubConsumer) Close() error { return nil }

type stubEventPublisher struct {
	events []*domain.Event
	err    error
}

func (s *stubEventPublisher) Publish(ctx context.Context, event *domain.Event) error {
	if s.err != nil {
		return s.err
	}
	s.events = append(s.events, event)
	return nil
}

type stubAlertPublisher struct {
	alerts []*domain.Alert
	err    error
}

func (s *stubAlertPublisher) Publish(ctx context.Context, alert *domain.Alert) error {
	if s.err != nil {
		return s.err
	}
	s.alerts = append(s.alerts, alert)
	return nil
}

type stubDLQPublisher struct {
	dlqs []*domain.DLQ
	err  error
}

func (s *stubDLQPublisher) Publish(ctx context.Context, dlq *domain.DLQ) error {
	if s.err != nil {
		return s.err
	}
	s.dlqs = append(s.dlqs, dlq)
	return nil
}

func mustSerializeEvent(t *testing.T, event *domain.Event) domain.Message {
	t.Helper()
	payload, err := serial.SerializeEvent(event)
	if err != nil {
		t.Fatalf("SerializeEvent failed: %v", err)
	}
	return domain.Message{
		Payload:   payload,
		Timestamp: event.Timestamp(),
	}
}

func newTestWorker(threshold int) (*Worker, *stubEventPublisher, *stubAlertPublisher, *stubDLQPublisher) {
	eventPub := &stubEventPublisher{}
	alertPub := &stubAlertPublisher{}
	dlqPub := &stubDLQPublisher{}
	w := NewWorker(
		&stubConsumer{},
		validator.NewValidator(100),
		aggregator.NewAggregator(time.Minute, threshold),
		eventPub,
		alertPub,
		dlqPub,
		NewMetrics(),
		0,
	)
	return w, eventPub, alertPub, dlqPub
}

func TestWorker_Handle_DeserializationErrorRoutesToDLQ(t *testing.T) {
	w, eventPub, alertPub, dlqPub := newTestWorker(3)

	msg := domain.Message{
		Payload:   []byte{0xFF, 0xFE, 0xFD, 0x00, 0x12},
		Timestamp: time.Now().UTC(),
	}

	if err := w.Handle(context.Background(), msg); err != nil {
		t.Fatalf("expected nil after successful DLQ publish, got: %v", err)
	}
	if len(dlqPub.dlqs) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(dlqPub.dlqs))
	}
	if len(eventPub.events) != 0 || len(alertPub.alerts) != 0 {
		t.Errorf("expected no valid events or alerts published")
	}

	snap := w.Metrics().Snapshot()
	if snap.ProcessedTotal != 1 || snap.DLQTotal != 1 || snap.ErrorsTotal != 0 {
		t.Errorf("unexpected metrics snapshot: %+v", snap)
	}
}

func TestWorker_Handle_ValidationErrorRoutesToDLQ(t *testing.T) {
	w, eventPub, alertPub, dlqPub := newTestWorker(3)

	// Invalid SourceID (uuid.Nil)
	invalidEvent := domain.NewEvent(uuid.New(), uuid.Nil, domain.EventTypeOverheat, time.Now().UTC())
	msg := mustSerializeEvent(t, invalidEvent)

	if err := w.Handle(context.Background(), msg); err != nil {
		t.Fatalf("expected nil after routing invalid event to DLQ, got: %v", err)
	}
	if len(dlqPub.dlqs) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(dlqPub.dlqs))
	}
	if !strings.Contains(dlqPub.dlqs[0].Reason, validator.ErrInvalidSourceID.Error()) {
		t.Errorf("expected DLQ reason to contain %q, got %q", validator.ErrInvalidSourceID.Error(), dlqPub.dlqs[0].Reason)
	}
	if len(eventPub.events) != 0 || len(alertPub.alerts) != 0 {
		t.Errorf("expected no valid events or alerts published")
	}
}

func TestWorker_Handle_DuplicateEventIgnored(t *testing.T) {
	w, eventPub, alertPub, dlqPub := newTestWorker(3)

	event := domain.NewEvent(uuid.New(), uuid.New(), domain.EventTypeVoltageDrop, time.Now().UTC().Truncate(time.Millisecond))
	msg := mustSerializeEvent(t, event)

	// First time: valid event published
	if err := w.Handle(context.Background(), msg); err != nil {
		t.Fatalf("first Handle failed: %v", err)
	}
	// Second time: duplicate ignored, NOT sent to DLQ
	if err := w.Handle(context.Background(), msg); err != nil {
		t.Fatalf("duplicate Handle should return nil, got: %v", err)
	}

	if len(eventPub.events) != 1 {
		t.Errorf("expected 1 valid event published, got %d", len(eventPub.events))
	}
	if len(dlqPub.dlqs) != 0 || len(alertPub.alerts) != 0 {
		t.Errorf("expected 0 DLQ and 0 alerts, got dlq=%d alerts=%d", len(dlqPub.dlqs), len(alertPub.alerts))
	}

	snap := w.Metrics().Snapshot()
	if snap.ProcessedTotal != 2 || snap.ValidEventsTotal != 1 || snap.DuplicatesTotal != 1 {
		t.Errorf("unexpected metrics snapshot: %+v", snap)
	}
}

func TestWorker_Handle_ValidEventsAndAlertAtThreshold(t *testing.T) {
	w, eventPub, alertPub, dlqPub := newTestWorker(3)
	sourceID := uuid.New()
	base := time.Now().UTC().Truncate(time.Millisecond)

	for i := 0; i < 3; i++ {
		ev := domain.NewEvent(uuid.New(), sourceID, domain.EventTypeMechanicalWarning, base.Add(time.Duration(i)*time.Second))
		if err := w.Handle(context.Background(), mustSerializeEvent(t, ev)); err != nil {
			t.Fatalf("Handle #%d failed: %v", i+1, err)
		}
	}

	if len(eventPub.events) != 3 {
		t.Errorf("expected 3 valid events published, got %d", len(eventPub.events))
	}
	if len(alertPub.alerts) != 1 {
		t.Fatalf("expected 1 alert published, got %d", len(alertPub.alerts))
	}
	if alertPub.alerts[0].SourceID() != sourceID {
		t.Errorf("alert SourceID mismatch: got %v, want %v", alertPub.alerts[0].SourceID(), sourceID)
	}
	if len(dlqPub.dlqs) != 0 {
		t.Errorf("expected 0 DLQ messages, got %d", len(dlqPub.dlqs))
	}

	snap := w.Metrics().Snapshot()
	if snap.ValidEventsTotal != 3 || snap.AlertsTotal != 1 || snap.DLQTotal != 0 {
		t.Errorf("unexpected metrics snapshot: %+v", snap)
	}
}

func TestWorker_Handle_PublishFailuresReturnError(t *testing.T) {
	pubErr := errors.New("kafka unavailable")

	t.Run("DLQ publish failure", func(t *testing.T) {
		w, _, _, dlqPub := newTestWorker(3)
		dlqPub.err = pubErr

		err := w.Handle(context.Background(), domain.Message{Payload: []byte{0xFF, 0xFE}})
		if !errors.Is(err, pubErr) {
			t.Fatalf("expected %v, got %v", pubErr, err)
		}
		if w.Metrics().Snapshot().ErrorsTotal != 1 {
			t.Errorf("expected ErrorsTotal=1, got %d", w.Metrics().Snapshot().ErrorsTotal)
		}
	})

	t.Run("Event publish failure", func(t *testing.T) {
		w, eventPub, alertPub, _ := newTestWorker(1)
		eventPub.err = pubErr

		ev := domain.NewEvent(uuid.New(), uuid.New(), domain.EventTypeOverheat, time.Now().UTC())
		err := w.Handle(context.Background(), mustSerializeEvent(t, ev))
		if !errors.Is(err, pubErr) {
			t.Fatalf("expected %v, got %v", pubErr, err)
		}
		if len(alertPub.alerts) != 0 {
			t.Errorf("alert should not be published when event publish fails")
		}
	})

	t.Run("Alert publish failure", func(t *testing.T) {
		w, eventPub, alertPub, _ := newTestWorker(1)
		alertPub.err = pubErr

		ev := domain.NewEvent(uuid.New(), uuid.New(), domain.EventTypeOverheat, time.Now().UTC())
		err := w.Handle(context.Background(), mustSerializeEvent(t, ev))
		if !errors.Is(err, pubErr) {
			t.Fatalf("expected %v, got %v", pubErr, err)
		}
		if len(eventPub.events) != 1 {
			t.Errorf("expected 1 event published before alert publish failed, got %d", len(eventPub.events))
		}
		if w.Metrics().Snapshot().ErrorsTotal != 1 {
			t.Errorf("expected ErrorsTotal=1, got %d", w.Metrics().Snapshot().ErrorsTotal)
		}
	})
}

func TestWorker_Run_GracefulShutdownWithEviction(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	consumer := &stubConsumer{
		consume: func(runCtx context.Context, handler domain.MessageHandler) error {
			<-runCtx.Done()
			return nil
		},
	}

	w := NewWorker(
		consumer,
		validator.NewValidator(10),
		aggregator.NewAggregator(time.Minute, 3),
		&stubEventPublisher{},
		&stubAlertPublisher{},
		&stubDLQPublisher{},
		NewMetrics(),
		5*time.Millisecond,
	)

	done := make(chan error, 1)
	go func() {
		done <- w.Run(ctx)
	}()

	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("expected nil on graceful shutdown, got: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Worker.Run did not shut down in time")
	}
}
