package engine

import (
	"log/slog"
	"sync/atomic"
	"time"
)

// Metrics tracks engine pipeline throughput, outcomes, and latency using lock-free atomics.
type Metrics struct {
	startedAt        time.Time
	processedTotal   atomic.Int64
	validEventsTotal atomic.Int64
	dlqTotal         atomic.Int64
	duplicatesTotal  atomic.Int64
	alertsTotal      atomic.Int64
	errorsTotal      atomic.Int64
	totalLatencyNs   atomic.Int64
	maxLatencyNs     atomic.Int64
}

// MetricsSnapshot is an immutable point-in-time view of engine metrics.
type MetricsSnapshot struct {
	ProcessedTotal   int64
	ValidEventsTotal int64
	DLQTotal         int64
	DuplicatesTotal  int64
	AlertsTotal      int64
	ErrorsTotal      int64
	AvgLatency       time.Duration
	MaxLatency       time.Duration
	ThroughputPerSec float64
	Uptime           time.Duration
}

// NewMetrics creates a new Metrics collector anchored at the current time.
func NewMetrics() *Metrics {
	return &Metrics{
		startedAt: time.Now(),
	}
}

func (m *Metrics) IncProcessed() { m.processedTotal.Add(1) }
func (m *Metrics) IncValid()     { m.validEventsTotal.Add(1) }
func (m *Metrics) IncDLQ()       { m.dlqTotal.Add(1) }
func (m *Metrics) IncDuplicate() { m.duplicatesTotal.Add(1) }
func (m *Metrics) IncAlert()     { m.alertsTotal.Add(1) }
func (m *Metrics) IncError()     { m.errorsTotal.Add(1) }

// RecordLatency adds a single message handling duration to the running totals and updates max latency.
func (m *Metrics) RecordLatency(d time.Duration) {
	ns := d.Nanoseconds()
	m.totalLatencyNs.Add(ns)

	for {
		currentMax := m.maxLatencyNs.Load()
		if ns <= currentMax {
			return
		}
		if m.maxLatencyNs.CompareAndSwap(currentMax, ns) {
			return
		}
	}
}

// Snapshot returns a consistent point-in-time summary of all collected metrics.
func (m *Metrics) Snapshot() MetricsSnapshot {
	processed := m.processedTotal.Load()
	totalNs := m.totalLatencyNs.Load()
	uptime := time.Since(m.startedAt)

	var avgLatency time.Duration
	if processed > 0 {
		avgLatency = time.Duration(totalNs / processed)
	}

	var throughput float64
	if secs := uptime.Seconds(); secs > 0 {
		throughput = float64(processed) / secs
	}

	return MetricsSnapshot{
		ProcessedTotal:   processed,
		ValidEventsTotal: m.validEventsTotal.Load(),
		DLQTotal:         m.dlqTotal.Load(),
		DuplicatesTotal:  m.duplicatesTotal.Load(),
		AlertsTotal:      m.alertsTotal.Load(),
		ErrorsTotal:      m.errorsTotal.Load(),
		AvgLatency:       avgLatency,
		MaxLatency:       time.Duration(m.maxLatencyNs.Load()),
		ThroughputPerSec: throughput,
		Uptime:           uptime,
	}
}

// LogSummary emits a structured summary log of current metrics.
func (m *Metrics) LogSummary(logger *slog.Logger) {
	if logger == nil {
		logger = slog.Default()
	}
	s := m.Snapshot()
	logger.Info("engine metrics summary",
		"processed_total", s.ProcessedTotal,
		"valid_events_total", s.ValidEventsTotal,
		"dlq_total", s.DLQTotal,
		"duplicates_total", s.DuplicatesTotal,
		"alerts_total", s.AlertsTotal,
		"errors_total", s.ErrorsTotal,
		"avg_latency", s.AvgLatency.String(),
		"max_latency", s.MaxLatency.String(),
		"throughput_per_sec", s.ThroughputPerSec,
	)
}
