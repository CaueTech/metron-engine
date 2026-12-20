package engine

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/CaueTech/metron-engine/internal/application/engine/aggregator"
	"github.com/CaueTech/metron-engine/internal/application/engine/validator"
	"github.com/CaueTech/metron-engine/internal/application/generator"
	"github.com/CaueTech/metron-engine/internal/domain"
	"github.com/CaueTech/metron-engine/internal/infra/serial"
	"github.com/google/uuid"
)

type noopEventPublisher struct{}

func (noopEventPublisher) Publish(context.Context, *domain.Event) error { return nil }

type noopAlertPublisher struct{}

func (noopAlertPublisher) Publish(context.Context, *domain.Alert) error { return nil }

type noopDLQPublisher struct{}

func (noopDLQPublisher) Publish(context.Context, *domain.DLQ) error { return nil }

// BenchmarkPipeline_EndToEnd measures the full chaos-generation-to-sink pipeline:
// GenerateEvent -> SerializeEvent -> Worker.Handle (Deserialize -> Validate -> Aggregate -> Publish).
func BenchmarkPipeline_EndToEnd(b *testing.B) {
	prevLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer slog.SetDefault(prevLogger)

	w := NewWorker(
		&stubConsumer{},
		validator.NewValidator(1000),
		aggregator.NewAggregator(time.Minute, 5),
		noopEventPublisher{},
		noopAlertPublisher{},
		noopDLQPublisher{},
		NewMetrics(),
		0,
	)

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		ev, err := generator.GenerateEvent()
		if err != nil {
			b.Fatalf("GenerateEvent failed: %v", err)
		}
		payload, err := serial.SerializeEvent(ev)
		if err != nil {
			b.Fatalf("SerializeEvent failed: %v", err)
		}
		msg := domain.Message{Payload: payload, Timestamp: ev.Timestamp()}
		if err := w.Handle(ctx, msg); err != nil {
			b.Fatalf("Handle failed: %v", err)
		}
	}
}

// BenchmarkPipeline_ValidEventsOnly measures steady-state throughput for valid events
// cycling across a pool of 10 robots with sliding window eviction active.
func BenchmarkPipeline_ValidEventsOnly(b *testing.B) {
	prevLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	defer slog.SetDefault(prevLogger)

	w := NewWorker(
		&stubConsumer{},
		validator.NewValidator(1000),
		aggregator.NewAggregator(time.Minute, 5),
		noopEventPublisher{},
		noopAlertPublisher{},
		noopDLQPublisher{},
		NewMetrics(),
		0,
	)

	sources := make([]uuid.UUID, 10)
	for i := range sources {
		sources[i] = uuid.New()
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		now := time.Now().UTC().Truncate(time.Millisecond)
		ev := domain.NewEvent(uuid.New(), sources[i%len(sources)], domain.EventTypeOverheat, now)
		payload, err := serial.SerializeEvent(ev)
		if err != nil {
			b.Fatalf("SerializeEvent failed: %v", err)
		}
		msg := domain.Message{Payload: payload, Timestamp: now}
		if err := w.Handle(ctx, msg); err != nil {
			b.Fatalf("Handle failed: %v", err)
		}
	}
}
