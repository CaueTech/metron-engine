package main

import (
	"testing"
	"time"
)

func TestLoadConfig_Defaults(t *testing.T) {
	cfg := loadConfig()

	if len(cfg.Brokers) != 1 || cfg.Brokers[0] != "localhost:9092" {
		t.Errorf("unexpected default Brokers: %v", cfg.Brokers)
	}
	if cfg.InputTopic != "gen-pool" {
		t.Errorf("InputTopic = %q, want %q", cfg.InputTopic, "gen-pool")
	}
	if cfg.ConsumerGroup != "metron-engine" {
		t.Errorf("ConsumerGroup = %q, want %q", cfg.ConsumerGroup, "metron-engine")
	}
	if cfg.AlertsTopic != "alerts" || cfg.DLQTopic != "dlq" || cfg.WarningsTopic != "warnings" {
		t.Errorf("unexpected output topics: alerts=%q dlq=%q warnings=%q", cfg.AlertsTopic, cfg.DLQTopic, cfg.WarningsTopic)
	}
	if cfg.SlidingWindowCapacity != 100 {
		t.Errorf("SlidingWindowCapacity = %d, want 100", cfg.SlidingWindowCapacity)
	}
	if cfg.AggregatorWindowDuration != time.Minute {
		t.Errorf("AggregatorWindowDuration = %v, want 1m", cfg.AggregatorWindowDuration)
	}
	if cfg.AggregatorThreshold != 5 {
		t.Errorf("AggregatorThreshold = %d, want 5", cfg.AggregatorThreshold)
	}
}

func TestLoadConfig_OverridesAndInvalidFallback(t *testing.T) {
	t.Setenv("KAFKA_BROKERS", "kafka-1:9092,kafka-2:9092")
	t.Setenv("KAFKA_INPUT_TOPIC", "custom-in")
	t.Setenv("SLIDING_WINDOW_CAPACITY", "500")
	t.Setenv("AGGREGATOR_WINDOW_DURATION", "2m30s")
	t.Setenv("AGGREGATOR_THRESHOLD", "not-a-number")

	cfg := loadConfig()

	if len(cfg.Brokers) != 2 || cfg.Brokers[1] != "kafka-2:9092" {
		t.Errorf("unexpected overridden Brokers: %v", cfg.Brokers)
	}
	if cfg.InputTopic != "custom-in" {
		t.Errorf("InputTopic = %q, want %q", cfg.InputTopic, "custom-in")
	}
	if cfg.SlidingWindowCapacity != 500 {
		t.Errorf("SlidingWindowCapacity = %d, want 500", cfg.SlidingWindowCapacity)
	}
	if cfg.AggregatorWindowDuration != 150*time.Second {
		t.Errorf("AggregatorWindowDuration = %v, want 2m30s", cfg.AggregatorWindowDuration)
	}
	// Invalid value must fall back to default (5).
	if cfg.AggregatorThreshold != 5 {
		t.Errorf("AggregatorThreshold = %d, want fallback 5", cfg.AggregatorThreshold)
	}
}
