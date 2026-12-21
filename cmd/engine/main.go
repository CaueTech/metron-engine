package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/CaueTech/metron-engine/internal/application/engine"
	"github.com/CaueTech/metron-engine/internal/application/engine/aggregator"
	"github.com/CaueTech/metron-engine/internal/application/engine/validator"
	"github.com/CaueTech/metron-engine/internal/infra/kafka"
)

type engineConfig struct {
	Brokers                    []string
	InputTopic                 string
	ConsumerGroup              string
	AlertsTopic                string
	DLQTopic                   string
	WarningsTopic              string
	SlidingWindowCapacity      int
	AggregatorWindowDuration   time.Duration
	AggregatorThreshold        int
	AggregatorEvictionInterval time.Duration
	MetricsLogInterval         time.Duration
}

func getEnv(key, fallback string) string {
	if value, exists := os.LookupEnv(key); exists && value != "" {
		return value
	}
	return fallback
}

func getIntEnv(key string, fallback int) int {
	raw, exists := os.LookupEnv(key)
	if !exists || raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		slog.Warn("invalid int env var, using fallback", "key", key, "value", raw, "fallback", fallback)
		return fallback
	}
	return v
}

func getDurationEnv(key string, fallback time.Duration) time.Duration {
	raw, exists := os.LookupEnv(key)
	if !exists || raw == "" {
		return fallback
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		slog.Warn("invalid duration env var, using fallback", "key", key, "value", raw, "fallback", fallback)
		return fallback
	}
	return d
}

func loadConfig() engineConfig {
	rawBrokers := getEnv("KAFKA_BROKERS", "localhost:9092")
	return engineConfig{
		Brokers:                    strings.Split(rawBrokers, ","),
		InputTopic:                 getEnv("KAFKA_INPUT_TOPIC", "gen-pool"),
		ConsumerGroup:              getEnv("KAFKA_CONSUMER_GROUP", "metron-engine"),
		AlertsTopic:                getEnv("KAFKA_ALERTS_TOPIC", "alerts"),
		DLQTopic:                   getEnv("KAFKA_DLQ_TOPIC", "dlq"),
		WarningsTopic:              getEnv("KAFKA_WARNINGS_TOPIC", "warnings"),
		SlidingWindowCapacity:      getIntEnv("SLIDING_WINDOW_CAPACITY", 100),
		AggregatorWindowDuration:   getDurationEnv("AGGREGATOR_WINDOW_DURATION", 1*time.Minute),
		AggregatorThreshold:        getIntEnv("AGGREGATOR_THRESHOLD", 5),
		AggregatorEvictionInterval: getDurationEnv("AGGREGATOR_EVICTION_INTERVAL", 1*time.Minute),
		MetricsLogInterval:         getDurationEnv("METRICS_LOG_INTERVAL", 30*time.Second),
	}
}

func run() error {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg := loadConfig()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info("starting metron engine",
		"brokers", cfg.Brokers,
		"input_topic", cfg.InputTopic,
		"consumer_group", cfg.ConsumerGroup,
		"warnings_topic", cfg.WarningsTopic,
		"alerts_topic", cfg.AlertsTopic,
		"dlq_topic", cfg.DLQTopic,
		"sliding_window_capacity", cfg.SlidingWindowCapacity,
		"aggregator_window", cfg.AggregatorWindowDuration,
		"aggregator_threshold", cfg.AggregatorThreshold,
	)

	consumer := kafka.NewConsumerAdapter(cfg.Brokers, cfg.InputTopic, cfg.ConsumerGroup)
	defer func() {
		if err := consumer.Close(); err != nil {
			logger.Error("failed to close consumer", "error", err)
		}
	}()

	eventPub := kafka.NewEventPublisher(cfg.Brokers, cfg.WarningsTopic)
	defer func() {
		if err := eventPub.Close(); err != nil {
			logger.Error("failed to close event publisher", "error", err)
		}
	}()

	alertPub := kafka.NewAlertPublisher(cfg.Brokers, cfg.AlertsTopic)
	defer func() {
		if err := alertPub.Close(); err != nil {
			logger.Error("failed to close alert publisher", "error", err)
		}
	}()

	dlqPub := kafka.NewDLQPublisher(cfg.Brokers, cfg.DLQTopic)
	defer func() {
		if err := dlqPub.Close(); err != nil {
			logger.Error("failed to close DLQ publisher", "error", err)
		}
	}()

	val := validator.NewValidator(cfg.SlidingWindowCapacity)
	agg := aggregator.NewAggregator(cfg.AggregatorWindowDuration, cfg.AggregatorThreshold)
	metrics := engine.NewMetrics()

	worker := engine.NewWorker(
		consumer,
		val,
		agg,
		eventPub,
		alertPub,
		dlqPub,
		metrics,
		cfg.AggregatorEvictionInterval,
	)

	// Periodic metrics logger goroutine.
	metricsCtx, stopMetrics := context.WithCancel(ctx)
	var metricsWG sync.WaitGroup
	metricsWG.Add(1)
	go func() {
		defer metricsWG.Done()
		ticker := time.NewTicker(cfg.MetricsLogInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				metrics.LogSummary(logger)
			case <-metricsCtx.Done():
				return
			}
		}
	}()

	runErr := worker.Run(ctx)
	if runErr != nil {
		logger.Error("engine worker stopped with error", "error", runErr)
	} else {
		logger.Info("engine worker shut down cleanly")
	}

	stopMetrics()
	metricsWG.Wait()
	metrics.LogSummary(logger)

	return runErr
}

func main() {
	if err := run(); err != nil {
		os.Exit(1)
	}
}
