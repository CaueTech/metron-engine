package engine

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/CaueTech/metron-engine/internal/application/engine/aggregator"
	"github.com/CaueTech/metron-engine/internal/application/engine/validator"
	"github.com/CaueTech/metron-engine/internal/domain"
	"github.com/CaueTech/metron-engine/internal/infra/serial"
)

// Worker orchestrates the engine processing pipeline:
// Consumer -> Deserialize -> Validate -> EventPublisher / Aggregator -> AlertPublisher / DLQPublisher.
type Worker struct {
	consumer         domain.EventConsumer
	validator        *validator.Validator
	aggregator       *aggregator.Aggregator
	eventPub         domain.EventPublisher
	alertPub         domain.AlertPublisher
	dlqPub           domain.DLQPublisher
	metrics          *Metrics
	evictionInterval time.Duration
}

// NewWorker injects all dependencies required to run the processing pipeline.
func NewWorker(
	consumer domain.EventConsumer,
	val *validator.Validator,
	agg *aggregator.Aggregator,
	eventPub domain.EventPublisher,
	alertPub domain.AlertPublisher,
	dlqPub domain.DLQPublisher,
	metrics *Metrics,
	evictionInterval time.Duration,
) *Worker {
	if metrics == nil {
		metrics = NewMetrics()
	}
	return &Worker{
		consumer:         consumer,
		validator:        val,
		aggregator:       agg,
		eventPub:         eventPub,
		alertPub:         alertPub,
		dlqPub:           dlqPub,
		metrics:          metrics,
		evictionInterval: evictionInterval,
	}
}

// Metrics returns the worker's Metrics collector.
func (w *Worker) Metrics() *Metrics {
	return w.metrics
}

// Run starts the background inactive-source eviction loop and blocks on consumer.Consume
// until ctx is canceled or an unrecoverable consumer/handler error occurs.
func (w *Worker) Run(ctx context.Context) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	if w.evictionInterval > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(w.evictionInterval)
			defer ticker.Stop()

			for {
				select {
				case <-ticker.C:
					w.aggregator.EvictInactive(time.Now().UTC())
				case <-runCtx.Done():
					return
				}
			}
		}()
	}

	err := w.consumer.Consume(runCtx, w.Handle)

	// Stop the eviction goroutine and wait for it to exit cleanly before returning.
	cancel()
	wg.Wait()

	return err
}

// Handle implements domain.MessageHandler for a single consumed message.
// Returning nil signals that the message was handled and its offset can be committed.
// Returning a non-nil error keeps the offset uncommitted for at-least-once redelivery.
func (w *Worker) Handle(ctx context.Context, msg domain.Message) error {
	start := time.Now()
	defer func() {
		w.metrics.RecordLatency(time.Since(start))
	}()
	w.metrics.IncProcessed()

	event, err := serial.DeserializeEvent(msg.Payload)
	if err != nil {
		slog.Warn("failed to deserialize event, routing to DLQ", "error", err)
		return w.sendToDLQ(ctx, msg, err.Error())
	}

	if err := w.validator.ValidatePayload(event, time.Now().UTC()); err != nil {
		if errors.Is(err, validator.ErrDuplicateEvent) {
			w.metrics.IncDuplicate()
			slog.Debug("duplicate event ignored", "event_id", event.ID(), "source_id", event.SourceID())
			return nil
		}

		slog.Warn("invalid event, routing to DLQ", "event_id", event.ID(), "source_id", event.SourceID(), "reason", err)
		return w.sendToDLQ(ctx, msg, err.Error())
	}

	if err := w.eventPub.Publish(ctx, event); err != nil {
		w.metrics.IncError()
		slog.Error("failed to publish validated event", "event_id", event.ID(), "source_id", event.SourceID(), "error", err)
		return err
	}
	w.metrics.IncValid()

	if alert := w.aggregator.Process(event); alert != nil {
		if err := w.alertPub.Publish(ctx, alert); err != nil {
			w.metrics.IncError()
			slog.Error("failed to publish alert", "alert_id", alert.ID(), "source_id", alert.SourceID(), "error", err)
			return err
		}
		w.metrics.IncAlert()
		slog.Info("alert published", "alert_id", alert.ID(), "source_id", alert.SourceID(), "timestamp", alert.Timestamp())
	}

	return nil
}

// sendToDLQ wraps the raw message and failure reason into a domain.DLQ and publishes it.
func (w *Worker) sendToDLQ(ctx context.Context, msg domain.Message, reason string) error {
	dlq := &domain.DLQ{
		Deadletter: msg,
		Reason:     reason,
	}
	if err := w.dlqPub.Publish(ctx, dlq); err != nil {
		w.metrics.IncError()
		slog.Error("failed to publish message to DLQ", "reason", reason, "error", err)
		return err
	}
	w.metrics.IncDLQ()
	return nil
}
