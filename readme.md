# Metron Engine

Metron Engine is a distributed event processing engine designed for real-time machine telemetry, validation, and anomaly detection.

The project simulates and processes high-throughput telemetry streams using Apache Kafka and Protocol Buffers. It includes a dedicated chaos generator capable of injecting realistic system anomalies—such as corrupted identifiers, invalid timestamps, and duplicate events—to test system resilience, routing, and Dead Letter Queue (DLQ) handling under adverse conditions.

---

## Architecture Overview

Built around a **Ports & Adapters (Hexagonal)** architecture:

- **Generator (Chaos Producer):** Simulates telemetry from a fixed pool of robots with configurable chaos rates and cooldowns, serializing compact Protobuf events to the `gen-pool` Kafka topic.
- **Engine (Stream Processor):** Consumes raw messages from `gen-pool` with manual offset commits (**at-least-once** delivery) and runs each message synchronously through:
  1. **Deserialization (`internal/infra/serial`):** Decodes Protobuf payloads into domain `Event` entities; malformed payloads are routed to `dlq`.
  2. **Validation (`internal/application/engine/validator`):** Enforces domain invariants (non-nil IDs, timestamp tolerance bounds, valid `EventType`) and deduplicates event IDs with a bounded **ring buffer** sliding window. Duplicates are ignored for idempotency; other failures go to `dlq` with the rejection reason in Kafka headers (`dlq-reason`).
  3. **Routing & Aggregation (`internal/application/engine/aggregator`):** Valid events are published to `warnings` and fed into a per-`SourceID` event-time sliding window. When a robot reaches the alert threshold within the configured window, an `Alert` is published to `alerts` and that robot's window resets to prevent alert storms. A background ticker periodically evicts inactive robot keys from memory.
- **Transport & Storage:** Powered by Apache Kafka (KRaft mode) with Protocol Buffers (`proto3`) contracts (`event.proto`, `alert.proto`) and per-topic durability policies (`RequireOne` for high-volume events, `RequireAll` for critical alerts and DLQ).

---

## Current Status

- [x] **Domain Model & Ports:** `Event`, `Alert`, `DLQ`, `Message`, and segregated publisher/consumer interfaces (`EventConsumer`, `EventPublisher`, `AlertPublisher`, `DLQPublisher`).
- [x] **Chaos Generation Logic:** Chaos index algorithm with a simulated robot pool and failure modes (corrupted `SourceID`, out-of-bounds timestamps, duplicated/nil event IDs).
- [x] **Schema & Contracts:** Protocol Buffers schemas (`event.proto`, `alert.proto`) compiled to Go with serialization unit tests.
- [x] **Stream Engine & Workers:** Validator (ring buffer deduplication), event-time Aggregator (with inactive-source eviction), Worker pipeline, and structured observability (`log/slog` + lock-free atomic metrics).
- [x] **Infrastructure:** Multi-stage Dockerfiles for both `generator` and `engine`, plus Docker Compose orchestration with deterministic topic initialization (`kafka-init`).

---

## Docker Compose & Kafka Topology

The `docker-compose.yml` file is not just a convenience wrapper—it defines key runtime guarantees that the application relies on:

- **Ordered startup via `kafka-init`:** Instead of relying on lazy auto-creation on the first message (which can fail with `Unknown Topic Or Partition` while partition leaders are still being elected in KRaft mode), `kafka-init` waits for `kafka` to pass its healthcheck, idempotently creates all four topics (`gen-pool`, `warnings`, `alerts`, `dlq`) with `--if-not-exists`, and exits cleanly. Both `generator` and `engine` depend on `kafka-init` (`condition: service_completed_successfully`), ensuring every topic and partition leader is ready before traffic starts.
- **Partitioning (`--partitions 3`):** Each topic is split into 3 partitions. Because publishers hash the `SourceID` as the Kafka message `Key`, all events from the same robot always land on the same partition (preserving per-robot ordering), while allowing up to 3 `engine` instances in the `metron-engine` consumer group to process partitions in parallel.
- **Replication (`--replication-factor 1`):** Sets 1 total copy per partition to match the single local broker (`KAFKA_NODE_ID: 1`). In a multi-broker production cluster, raising this to `3` pairs with `kafka.RequireAll` on `alerts` and `dlq` to guarantee zero data loss on broker failure.
- **Resilience (`restart: on-failure`):** Automatically restarts the `engine` container on transient broker/network errors while still allowing clean manual stops (`docker compose stop engine`) for graceful shutdown testing.

Key environment variables configured in `docker-compose.yml`:

| Service | Variable | Default | Purpose |
| --- | --- | --- | --- |
| `generator` | `GENERATOR_COOLDOWN` | `1s` | Interval between generated events |
| `engine` | `SLIDING_WINDOW_CAPACITY` | `100` | Ring buffer size for event ID deduplication |
| `engine` | `AGGREGATOR_WINDOW_DURATION` | `1m` | Event-time sliding window per `SourceID` |
| `engine` | `AGGREGATOR_THRESHOLD` | `5` | Valid events in window required to emit an `Alert` |
| `engine` | `AGGREGATOR_EVICTION_INTERVAL` | `1m` | Background cleanup interval for idle robot keys |
| `engine` | `METRICS_LOG_INTERVAL` | `30s` | Periodic structured metrics summary interval |

---

## Running & Testing

### Run the full stack locally

```bash
docker compose up --build
```

Follow live logs from the generator and engine:

```bash
docker compose logs -f engine generator
```

Test horizontal scaling across the 3 partitions:

```bash
docker compose up --scale engine=3
```

Test graceful shutdown and at-least-once offset recovery:

```bash
docker compose stop engine
# Wait a few seconds while generator keeps producing to gen-pool
docker compose start engine
```

### Run unit tests & benchmarks

```bash
# Full test suite with race detector
go test -race ./...

# Pipeline and validator benchmarks
go test -run=^$ -bench=. -benchmem -count=3 ./internal/application/engine/...
```

---

## Observability & Performance Metrics

### Runtime Metrics (`log/slog`)

Every `METRICS_LOG_INTERVAL` (and on graceful shutdown), the engine emits an `engine metrics summary` log collected via lock-free `sync/atomic` counters:

- **Latency (`avg_latency`, `max_latency`):** Measures end-to-end execution time inside `Worker.Handle` (`Deserialize` -> `Validate` -> `Publish` -> `Aggregate` -> `Alert/DLQ`). In local Docker runs (~3–4 ms), virtually all of this latency is the Kafka network/disk roundtrip rather than Go CPU processing. `max_latency` highlights tail-latency spikes.
- **Throughput (`throughput_per_sec`):** Average messages processed per second since startup (`processed_total / uptime`). Under low generator rates (e.g. `1s` cooldown), this reflects the input rate rather than the engine's upper ceiling.
- **Traffic & Health Counters:** `processed_total`, `valid_events_total`, `dlq_total`, `duplicates_total`, `alerts_total`, and `errors_total` (which tracks publish failures where offsets were kept uncommitted; should remain `0` during healthy operation).

### In-Memory Benchmarks (Baseline vs. Ring Buffer)

Replacing slice reslicing (`s.queue = s.queue[1:]`) in `validator/sliding_window.go` with a fixed-size **ring buffer** eliminated steady-state slice reallocations (mean of 3 runs on Intel Core i5-12400F, `go test -benchmem`):

| Benchmark | Before (`s.queue[1:]`) | After (Ring Buffer) | Improvement |
| --- | --- | --- | --- |
| `BenchmarkSlidingManager_SteadyStateEviction` | 142.8 ns/op · 61 B/op | 125.4 ns/op · 16 B/op | -12.2% latency · -73.8% memory (0 B/op in buffer; 16 B/op from test `uuid.New()`) |
| `BenchmarkPipeline_ValidEventsOnly` | 1562 ns/op · 749 B/op | 1468 ns/op · 703 B/op | -6.0% latency (~681k events/s) · -6.1% memory |
| `BenchmarkPipeline_EndToEnd` | 1540 ns/op · 837 B/op | 1518 ns/op · 803 B/op | ~659k events/s · -4.1% memory |

> **Caveat (In-Memory vs. Live Docker Performance):** The benchmark figures above (~1.5 µs/op) isolate pure Go CPU and memory overhead using no-op publishers and discarded logs. In a real Docker Compose run, per-message latency rises to ~2–5 ms — this is expected and does not indicate a bottleneck in the Go pipeline. Virtually all of that difference comes from local TCP communication across Docker's virtual bridge network, Kafka broker processing, and durable disk log appends (`RequiredAcks`).

#### Producer Batching Trade-off (Latency vs. Throughput)

By default, `kafka-go`'s `kafka.Writer` buffers up to `BatchSize: 100` messages or waits up to `BatchTimeout: 1s` before flushing. For a sequential consumer publishing one message per `Handle` call, that default introduces ~1 s of artificial waiting per publish.

- **Current setup (`BatchSize: 1`):** Configured in `internal/infra/kafka/publisher.go` so each synchronous `WriteMessages` call flushes immediately to Kafka. This minimizes per-message latency (~2–5 ms) and keeps consumer group lag near zero for the current sequential pipeline.
- **Alternative approach (`BatchTimeout`, e.g. `10ms` with default `BatchSize: 100`):** Better suited if multiple concurrent goroutines share a single writer under heavy load—it caps single-message wait time at 10 ms while still allowing `kafka-go` to group concurrent bursts into fewer TCP requests for higher aggregate throughput.

---

## Tech Stack

- **Language:** Go (1.25+)
- **Streaming:** Apache Kafka (KRaft mode, via `kafka-go`)
- **Serialization:** Protocol Buffers (`proto3`)
- **Observability:** Structured logging (`log/slog`) & atomic runtime metrics
- **Containerization:** Docker & Docker Compose (Multi-stage builds)

---

## License

This project is licensed under the [MIT License](LICENSE).
