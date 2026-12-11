# Inference-Mesh

[![CI](https://github.com/adetuire/inference-mesh/actions/workflows/ci.yml/badge.svg)](https://github.com/adetuire/inference-mesh/actions/workflows/ci.yml)

Inference-Mesh is a Go gateway and Python worker pool for streaming LLM responses. Clients send HTTP requests and receive tokens one by one over Server-Sent Events (SSE), while the gateway handles per-tenant rate limits in Redis, routes around dead workers over gRPC, exposes Prometheus metrics, and logs finished requests to PostgreSQL through Redpanda (Kafka).

## Architecture

```mermaid
flowchart LR
    Client["Client (HTTP / SSE)"] --> Gateway["Go Gateway (:8080)"]

    subgraph Control["Rate Limiting & Metrics"]
        Redis["Redis (:6379) - Lua Rate Limiter"]
        Prom["Prometheus (/metrics)"]
    end

    Gateway -->|"INCR / PEXPIRE"| Redis
    Gateway -.->|"TTFT & Counters"| Prom

    subgraph Workers["Python gRPC Worker Pool"]
        W1["Worker 1 (:50051) - Mock / Apple MLX"]
        W2["Worker 2 (:50052) - Mock / Apple MLX"]
    end

    Gateway -->|"gRPC Stream - Least Busy"| W1
    Gateway -->|"gRPC Stream + HealthCheck"| W2

    subgraph Telemetry["Async Telemetry Pipeline"]
        Kafka["Redpanda / Kafka (:19092) - inference.traces"]
        Consumer["Go Telemetry Consumer"]
        PG["PostgreSQL 16 (:5432) - inference_traces"]
    end

    Gateway -->|"Non-blocking Channel"| Kafka
    Kafka --> Consumer
    Consumer -->|"Safe INSERT (No Duplicates)"| PG
```

## How It Works

- **Least-busy routing and retries (`gateway/router.go`):** Each worker has a lock-free active-request counter (`atomic.Int64`). The gateway checks worker health every 3 seconds, picks the healthy worker with the fewest active streams, and retries on another worker if a stream fails before the first token goes out.
- **Per-tenant rate limiting (`gateway/ratelimit.go`):** A single Redis Lua script checks and increments each tenant's quota (`X-Tenant-ID`) in one step so sudden bursts cannot slip past the cap. If Redis goes down, the gateway falls back to an in-memory limiter so traffic keeps moving.
- **Clean stream cancellation (`gateway/main.go`, `worker/server.py`):** If a user closes their browser mid-response, Go cancels `context.Context`, gRPC aborts the stream, and Python cleans up its active-request count in a `try / finally` block.
- **Non-blocking request logging (`gateway/telemetry.go`, `consumer/main.go`):** Finished traces go into a bounded Go channel so Kafka latency never slows down token streaming. A separate Go consumer reads from `inference.traces` and writes to PostgreSQL with `ON CONFLICT (request_id) DO NOTHING` so retries never create duplicate rows.
- **Two Python backends (`worker/backends.py`):** Includes a fast mock model for automated tests and an Apple Silicon MLX backend running 4-bit quantized `mlx-community/Qwen2.5-0.5B-Instruct-4bit`.

## Measured Benchmarks (Apple M5 Pro)

| Test Scenario | Throughput | Status | TTFT (p50 / p95 / p99) | Total Latency (p50 / p95 / p99) |
| :--- | :--- | :--- | :--- | :--- |
| Steady-state (2 mock workers, 100 reqs, concurrency 20) | 73.6 req/s | 100 / 100 `200 OK` | 108ms / 118ms / 123ms | 264ms / 281ms / 282ms |
| Graceful drain (`Ctrl+C` Worker 1 mid-run, 150 reqs) | 70.5 req/s | 150 / 150 `200 OK` (0 dropped) | 107ms / 114ms / 114ms | 6 active streams drained cleanly |
| Apple Silicon MLX (`Qwen2.5-0.5B-Instruct-4bit`) | Local GPU | Streaming SSE | 73ms warm (1,095ms cold compile) | <1ms warm gateway overhead |

Across 250 requests recorded on `/metrics`, average end-to-end TTFT was **106.4 ms** compared to **104.8 ms** inside Python—**1.6 ms** of mean overhead for Go routing, Redis rate limiting, and gRPC.

## Live Telemetry Dashboard

![Grafana Live Telemetry](docs/grafana-dashboard.png)

## Quick Start

### Option 1: Full stack in one command (Docker)

Spins up all 9 services—Go gateway, 2 Python gRPC workers, Go Kafka consumer, Redis, Redpanda, PostgreSQL, Prometheus, and Grafana:

```bash
docker compose up --build -d
```

Send a streaming request, verify the trace in PostgreSQL, and open the live Grafana dashboard at **http://localhost:3000** (no login required):

```bash
curl -N -X POST http://localhost:8080/generate \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: ire" \
  -d '{"model":"mock-llama","prompt":"hello docker","max_tokens":5}'

docker exec -it inference-mesh-postgres-1 \
  psql -U inference -d inference_mesh \
  -c "SELECT request_id, tenant_id, worker_addr, status, end_to_end_ms, output_tokens FROM inference_traces ORDER BY created_at DESC LIMIT 5;"
```

To run the load generator or stop the stack:

```bash
go run bench/loadtest.go
docker compose down
```

### Option 2: Run locally with Apple Silicon MLX

Start only the backing stores (`docker compose up -d redis redpanda postgres`), then run two workers, the consumer, and the gateway locally:

```bash
# Workers (pass --backend mlx on Apple Silicon for Qwen2.5-0.5B-Instruct-4bit)
cd worker && source ../.venv/bin/activate
python server.py --port 50051 --backend mlx
python server.py --port 50052 --backend mlx

# Consumer & Gateway (in separate terminals)
cd consumer && go run .
cd gateway && go run .
```

### Run tests

```bash
cd gateway && go test -race ./...
cd ../worker && pytest
```
