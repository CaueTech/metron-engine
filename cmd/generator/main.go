package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/CaueTech/metron-engine/internal/application/generator"
	"github.com/CaueTech/metron-engine/internal/infra/kafka"
)

func getEnv(key, fallback string) string {
	if value, exists := os.LookupEnv(key); exists {
		return value
	}
	return fallback

	/*
		This if block may seem strange, but it is a Go technique called a simple statement. It first executes value, exists := os.LookupEnv() and then checks the condition using exists.
	*/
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

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	rawBrokers := getEnv("KAFKA_BROKERS", "localhost:9092")
	topic := getEnv("KAFKA_TOPIC", "events")
	cooldown := getDurationEnv("GENERATOR_COOLDOWN", 1*time.Second)

	brokers := strings.Split(rawBrokers, ",")
	// This strings.Split() simulates a case where there are multiple Kafka brokers in a cluster, even though the project only needs a single Kafka instance at the moment.

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	// When this function ends, we stop listening to signals.
	defer stop()

	slog.Info("connecting generator to Kafka", "service", "generator", "brokers", brokers, "topic", topic, "cooldown", cooldown)

	publisher := kafka.NewEventPublisher(brokers, topic)
	defer func() {
		if err := publisher.Close(); err != nil {
			slog.Error("failed to close event publisher", "service", "generator", "error", err)
		}
	}()

	service := generator.NewGeneratorService(publisher)

	// Defines the duration for every Event generated (which are posted in Kafka's topic "gen-pool").
	ticker := time.NewTicker(cooldown)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if err := service.Run(ctx); err != nil {
				slog.Warn("failed to run generator service", "service", "generator", "error", err)
				continue
			}

			slog.Info("event generated and published", "service", "generator")

		case <-ctx.Done():
			slog.Info("shutdown signal received, stopping generator", "service", "generator")
			return
		}
	}
}
