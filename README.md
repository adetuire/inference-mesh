# Inference-Mesh

[[https://github.com/adetuire/inference-mesh/actions/workflows/ci.yml/badge.svg]](https://github.com/adetuire/inference-mesh/actions/workflows/ci.yml)

Inference-Mesh is a Go and Python gateway for routing streaming LLM requests across multiple worker processes. Clients talk to the Go gateway over HTTP/SSE, and the gateway talks to Python model workers over gRPC (HTTP/2).

I built this to practice the systems side of serving models: per-tenant rate limiting in Redis, least-in-flight routing, worker health checks, cancellation propagation across Go and Python, and local 4-bit quantized inference on Apple Silicon.

## How it fits together

```mermaid
flowchart LR
    C["HTTP / SSE Client"] -->|"POST /generate (X-Tenant-ID)"| G["Go Gateway (:8080)"]
    G -->|"Lua INCR + PEXPIRE"| R["Redis (:6379)"]
    G -.->|"Fallback if Redis is down"| M["In-Memory Limiter"]
    G -->|"gRPC Stream + HealthCheck"| W1["Python Worker 1 (:50051)"]
    G -->|"gRPC Stream + HealthCheck"| W2["Python Worker 2 (:50052)"]
    G -->|"GET /metrics"| P["Prometheus"]
```

* **`gateway/` (Go):** Accepts `POST /generate` requests, checks per-tenant rate limits via an atomic Redis Lua script (falling back to an in-memory token bucket if Redis times out), picks the healthy worker with the fewest active streams, and flushes tokens back over SSE. Exposes Prometheus metrics at `/metrics`.
* **`worker/` (Python):** Implements the gRPC `InferenceService` (`Generate` and `HealthCheck`). Supports a fast `mock` backend for unit tests and load testing, plus an `mlx` backend that runs 4-bit quantized models (`mlx-community/Qwen2.5-0.5B-Instruct-4bit`) on Apple Silicon.
* **`proto/`:** Shared `proto3` service contract compiled into both Go and Python.
* **`bench/`:** A small Go load generator (`bench/loadtest.go`) that fires concurrent SSE streams and reports throughput and TTFT percentiles.

## Benchmarks (Apple M5 Pro)

| Test | Concurrency | Throughput | Success | End-to-End TTFT (p50 / p95 / p99) | Notes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 2 mock workers, 100 requests | 20 | 73.6 req/s | 100/100 | 108 ms / 118 ms / 123 ms | 1.6 ms average gateway + Redis + gRPC overhead |
| 2 mock workers, 150 requests (kill worker 1 mid-run) | 20 | 70.5 req/s | 150/150 | 107 ms / 114 ms / 114 ms | Worker 1 drained 6 active streams on `Ctrl+C`; 0 dropped |
| 1 MLX worker (`Qwen2.5-0.5B-Instruct-4bit`) | 1 | - | 100% | 73 ms warm (1,095 ms cold) | Under 1 ms gateway overhead on a warm connection |

## Running it locally

### 1. Start Redis and two Python workers
```bash
docker run -d --name inference-redis -p 6379:6379 redis:7-alpine

# Terminal 1 (swap --backend mock for --backend mlx on Apple Silicon)
cd worker && source ../.venv/bin/activate
python server.py --port 50051 --backend mock

# Terminal 2
cd worker && source ../.venv/bin/activate
python server.py --port 50052 --backend mock
```

### 2. Start the Go gateway
```bash
cd gateway && go run .
```

### 3. Send a request or run the load test
```bash
curl -N -X POST http://localhost:8080/generate \
  -H "Content-Type: application/json" \
  -H "X-Tenant-ID: demo" \
  -d '{"model":"qwen2.5-0.5b-4bit","prompt":"Explain consistent hashing in 2 sentences.","max_tokens":80}'

# Load test (100 concurrent streaming requests across 25 tenants)
go run bench/loadtest.go -n 100 -c 20 -tenants 25 -max-tokens 5

# Check Prometheus metrics
curl -s http://localhost:8080/metrics | grep "^inference_"
```

### 4. Run tests
```bash
cd gateway && go test -v -race ./...
python -m pytest -v worker/test_server.py
```

Design notes and bugs I ran into while building this are in `ARCHITECTURE.md`.
