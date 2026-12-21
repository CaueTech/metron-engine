package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/CaueTech/metron-engine/internal/domain"
	"github.com/CaueTech/metron-engine/internal/infra/serial"
	"github.com/segmentio/kafka-go"
)

var (
	ErrWriterPublish = errors.New("writing error occurred while trying to publish a message to Kafka")
	ErrWriterClose   = errors.New("couldn't close the kafka writer properly")
	ErrNullDLQ       = errors.New("dlq message cannot be nil")
)

// Compile-time checks to ensure each adapter satisfies its domain port.
var (
	_ domain.EventPublisher = (*EventPublisher)(nil)
	_ domain.AlertPublisher = (*AlertPublisher)(nil)
	_ domain.DLQPublisher   = (*DLQPublisher)(nil)
)

// Internal interface satisfied by *kafka.Writer in production and by fakes in unit tests.
type messageWriter interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

type basePublisher struct {
	writer messageWriter
}

type EventPublisher struct {
	*basePublisher
}

type AlertPublisher struct {
	*basePublisher
}

type DLQPublisher struct {
	*basePublisher
}

func newKafkaWriter(brokers []string, topic string, acks kafka.RequiredAcks) *kafka.Writer {
	return &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Topic:                  topic,
		Balancer:               &kafka.Hash{},
		RequiredAcks:           acks,
		WriteTimeout:           10 * time.Second,
		AllowAutoTopicCreation: true,
		// Flush immediately on single-message sequential publishes instead of waiting
		// for kafka-go's default 1s BatchTimeout.
		BatchSize: 1,
	}
}

func NewEventPublisher(brokers []string, topic string) *EventPublisher {
	return &EventPublisher{
		basePublisher: &basePublisher{
			writer: newKafkaWriter(brokers, topic, kafka.RequireOne),
		},
	}
}

func NewAlertPublisher(brokers []string, topic string) *AlertPublisher {
	return &AlertPublisher{
		basePublisher: &basePublisher{
			writer: newKafkaWriter(brokers, topic, kafka.RequireAll),
		},
	}
}

func NewDLQPublisher(brokers []string, topic string) *DLQPublisher {
	return &DLQPublisher{
		basePublisher: &basePublisher{
			writer: newKafkaWriter(brokers, topic, kafka.RequireAll),
		},
	}
}

func (b *basePublisher) write(ctx context.Context, msg kafka.Message) error {
	if err := b.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("%w: %w", ErrWriterPublish, err)
	}
	return nil
}

func (b *basePublisher) Close() error {
	if err := b.writer.Close(); err != nil {
		return fmt.Errorf("%w: %w", ErrWriterClose, err)
	}
	return nil
}

func (p *EventPublisher) Publish(ctx context.Context, event *domain.Event) error {
	bytes, err := serial.SerializeEvent(event)
	if err != nil {
		return err
	}

	message := kafka.Message{
		Value: bytes,
		Key:   []byte(event.SourceID().String()),
	}

	return p.write(ctx, message)
}

func (p *AlertPublisher) Publish(ctx context.Context, alert *domain.Alert) error {
	bytes, err := serial.SerializeAlert(alert)
	if err != nil {
		return err
	}

	message := kafka.Message{
		Value: bytes,
		Key:   []byte(alert.SourceID().String()),
	}

	return p.write(ctx, message)
}

func (p *DLQPublisher) Publish(ctx context.Context, dlq *domain.DLQ) error {
	if dlq == nil {
		return ErrNullDLQ
	}

	message := kafka.Message{
		Value: dlq.Deadletter.Payload,
		Time:  dlq.Deadletter.Timestamp,
		Headers: []kafka.Header{
			{
				Key:   "dlq-reason",
				Value: []byte(dlq.Reason),
			},
		},
	}

	return p.write(ctx, message)
}