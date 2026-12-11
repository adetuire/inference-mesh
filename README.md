# Inference-Mesh

[![CI](https://github.com/adetuire/inference-mesh/actions/workflows/ci.yml/badge.svg)](https://github.com/adetuire/inference-mesh/actions/workflows/ci.yml)

Inference-Mesh is a Go HTTP/SSE-to-gRPC gateway and Python worker pool for streaming LLM inference. It handles per-tenant rate limiting in Redis, least-in-flight routing with pre-first-token failover, cross-language stream cancellation, Prometheus metrics, and asynchronous request tracing through Redpanda (Kafka) into PostgreSQL.

## Architecture

```mermaid
flowchart LR
    Client["Client (HTTP / SSE)"] --> Gateway["Go Gateway (:8080)"]

    subgraph Control["Rate Limiting & Metrics"]
        Redis["Redis (:6379) - Atomic Lua Limiter"]
        Prom["Prometheus (/metrics)"]
    end

    Gateway -->|"INCR / PEXPIRE"| Redis
    Gateway -.->|"TTFT & Counters"| Prom

    subgraph Workers["Python gRPC Worker Pool"]
        W1["Worker 1 (:50051) - Mock / Apple MLX"]
        W2["Worker 2 (:50052) - Mock / Apple MLX"]
    end

    Gateway -->|"gRPC Stream - Least-In-Flight"| W1
    Gateway -->|"gRPC Stream + HealthCheck"| W2

    subgraph Telemetry["Async Telemetry Pipeline"]
        Kafka["Redpanda / Kafka (:19092) - inference.traces"]
        Consumer["Go Telemetry Consumer"]
        PG["PostgreSQL 16 (:5432) - inference_traces"]
    end

    Gateway -->|"Non-blocking Buffered Channel"| Kafka
    Kafka --> Consumer
    Consumer -->|"Idempotent INSERT"| PG
```

## How It Works

- **Least-in-flight routing and failover (`gateway/router.go`):** Tracks active streams per worker with atomic counters, polls `HealthCheck` every 3 seconds, and retries on another healthy worker if a stream fails before the first token is sent.
- **Per-tenant rate limiting (`gateway/ratelimit.go`):** Runs an atomic Lua script (`INCR`/`PEXPIRE`/`PTTL`) in Redis per `X-Tenant-ID`, falling back to an in-memory limiter if Redis is unavailable so traffic keeps flowing.
- **Cross-language cancellation (`gateway/main.go`, `worker/server.py`):** Closing an HTTP/SSE connection cancels the Go `context.Context`, which aborts the gRPC stream and triggers a `try / finally` cleanup in Python so in-flight counts stay accurate.
- **Async telemetry (`gateway/telemetry.go`, `consumer/main.go`):** Completed requests are pushed onto a non-blocking buffered channel so Kafka latency never sits on the token-streaming path. A standalone Go consumer reads from `inference.traces` and writes idempotently to PostgreSQL (`ON CONFLICT (request_id) DO NOTHING`).
- **Pluggable Python backends (`worker/backends.py`):** Ships with a deterministic `MockBackend` for fast CI tests and an `MLXBackend` running 4-bit quantized `mlx-community/Qwen2.5-0.5B-Instruct-4bit` on Apple Silicon.

## Measured Benchmarks (Apple M5 Pro)

| Test Scenario | Throughput | Status | TTFT (p50 / p95 / p99) | Total Latency (p50 / p95 / p99) |
| :--- | :--- | :--- | :--- | :--- |
| Steady-state (2 mock workers, 100 reqs, concurrency 20) | 73.6 req/s | 100 / 100 `200 OK` | 108ms / 118ms / 123ms | 264ms / 281ms / 282ms |
| Graceful drain chaos (`Ctrl+C` Worker 1 mid-run, 150 reqs) | 70.5 req/s | 150 / 150 `200 OK` (0 dropped) | 107ms / 114ms / 114ms | 6 active streams drained cleanly |
| Apple Silicon MLX (`Qwen2.5-0.5B-Instruct-4bit`) | Warm local GPU | Streaming SSE | 73ms warm (1,095ms cold compile) | <1ms warm gateway overhead |

Across 250 requests captured on `/metrics`, average end-to-end TTFT was **106.4 ms** against **104.8 ms** worker-side TTFT—a **1.6 ms** mean overhead across Go routing, Redis rate limiting, and gRPC serialization.


## Live Telemetry Dashboard

![Grafana Live Telemetry](docs/grafana-dashboard.png)

## Quick Start

### 1. Start infrastructure (Redis, Redpanda, PostgreSQL)

```bash
docker compose up -d
```

### 2. Start two Python gRPC workers

```bash
cd worker
source .venv/bin/activate
python server.py --port 50051 --backend mock
# In a second terminal:
python server.py --port 50052 --backend mock
```

Pass `--backend mlx` on Apple Silicon to serve `mlx-community/Qwen2.5-0.5B-Instruct-4bit`.

### 3. Start the Go telemetry consumer and gateway

```bash
# Terminal 3: Kafka -> PostgreSQL consumer
cd consumer && go run .

# Terminal 4: HTTP/SSE -> gRPC gateway
cd gateway && go run .
```

### 4. Send a streaming request and verify the trace in PostgreSQL

```bash
curl -N -X POST http://localhost:8080/generate \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: ire" \
  -d '{"model":"mock-llama","prompt":"hello kafka","max_tokens":5}'

docker exec -it inference-mesh-postgres-1 \
  psql -U inference -d inference_mesh \
  -c "SELECT request_id, tenant_id, worker_addr, status, end_to_end_ms, output_tokens FROM inference_traces ORDER BY created_at DESC LIMIT 5;"
```

### 5. Run tests and load generator

```bash
cd gateway && go test -race ./...
cd ../worker && pytest
cd ../bench && go run loadtest.go
```
