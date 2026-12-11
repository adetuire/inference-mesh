# Inference-Mesh

[[https://github.com/adetuire/inference-mesh/actions/workflows/ci.yml/badge.svg]](https://github.com/adetuire/inference-mesh/actions/workflows/ci.yml)

Inference-Mesh is a Go HTTP/SSE-to-gRPC gateway and Python worker pool for streaming LLM inference. It handles per-tenant rate limiting in Redis, least-in-flight routing with pre-first-token failover, cross-language stream cancellation, Prometheus metrics, and asynchronous request tracing through Redpanda (Kafka) into PostgreSQL.

## Architecture

```mermaid
flowchart LR
    Client["Client (HTTP / SSE)"] --> Gateway["Go Gateway (:8080)"]

    subgraph Control["Rate Limiting & Metrics"]
        Redis["Redis (:6379)<br/>Atomic Lua Limiter"]
        Prom["Prometheus (/metrics)"]
    end

    Gateway -->|"INCR / PEXPIRE"| Redis
    Gateway -.->|"TTFT & Counters"| Prom

    subgraph Workers["Python gRPC Worker Pool"]
        W1["Worker 1 (:50051)<br/>Mock / Apple MLX"]
        W2["Worker 2 (:50052)<br/>Mock / Apple MLX"]
    end

    Gateway -->|"gRPC Stream (Least-In-Flight)"| W1
    Gateway -->|"gRPC Stream + HealthCheck"| W2

    subgraph Telemetry["Async Telemetry Pipeline"]
        Kafka["Redpanda / Kafka (:19092)<br/>Topic: inference.traces"]
        Consumer["Go Telemetry Consumer"]
        PG["PostgreSQL 16 (:5432)<br/>Table: inference_traces"]
    end

    Gateway -->|"Non-blocking Buffered Channel"| Kafka
    Kafka --> Consumer
    Consumer -->|"Idempotent INSERT (ON CONFLICT DO NOTHING)"| PG

cat <<'EOF' > ~/Projects/inference-mesh/ARCHITECTURE.md
# Architecture

Inference-Mesh splits request handling into four isolated layers so rate limiting, token streaming, and telemetry storage never block each other.

## Request Lifecycle

1. **Ingress & Rate Limiting (`gateway/main.go`, `gateway/ratelimit.go`):**
   - Clients send `POST /generate` with an `X-Tenant-ID` header and open a Server-Sent Events (SSE) stream.
   - Before touching a worker, the gateway runs an atomic Redis Lua script (`INCR` / `PEXPIRE` / `PTTL`) keyed by tenant. Requests over the window limit get `429 Too Many Requests` with a `Retry-After` header.
   - If Redis is unreachable, the gateway fails open to a local `MemoryLimiter` instead of dropping all traffic.

2. **Routing & Pre-First-Token Failover (`gateway/router.go`):**
   - A background loop calls the gRPC `HealthCheck` RPC on each worker every 3 seconds and updates its health flag.
   - Incoming requests pick the healthy worker with the lowest atomic in-flight count.
   - If a worker fails before streaming the first token, the gateway automatically retries on the next healthy worker. Once the first token reaches the client, retries stop to avoid duplicating output.

3. **Streaming & Cross-Language Cancellation (`proto/inference.proto`, `worker/server.py`, `worker/backends.py`):**
   - The gateway opens a gRPC server-streaming `Generate` RPC to the selected Python worker.
   - The worker uses a 1-token lookahead buffer to mark `is_final` accurately and guards its `_inflight` counter in a `try / finally` block.
   - If the HTTP client disconnects mid-stream, Go cancels `context.Context`, gRPC aborts the stream, Python catches `GeneratorExit`, and the worker decrements `_inflight` immediately.
   - Backends are swappable via `--backend mock` (deterministic CI testing) or `--backend mlx` (4-bit `mlx-community/Qwen2.5-0.5B-Instruct-4bit` on Apple Silicon).

4. **Metrics & Async Telemetry (`gateway/metrics.go`, `gateway/telemetry.go`, `consumer/main.go`, `db/init.sql`):**
   - The gateway records end-to-end TTFT, worker TTFT, request counts, and rate-limit rejections on `/metrics` for Prometheus.
   - When a stream finishes (or errors/cancels), the gateway sends a JSON trace event into a non-blocking buffered Go channel (`select { case ch <- evt: default: drop }`). A background goroutine batches writes to Redpanda (Kafka) on topic `inference.traces`. If Kafka stalls, token streaming is unaffected and `inference_telemetry_dropped_total` increments.
   - A separate Go consumer (`consumer/main.go`) reads from `inference.traces` and inserts rows into PostgreSQL 16 (`inference_traces`) using `ON CONFLICT (request_id) DO NOTHING`, making retries safe against duplicate writes.

## Key Trade-offs

- **Fail-open rate limiting:** Prioritizes availability over strict global quotas during a Redis outage, falling back to per-instance memory limits.
- **Pre-first-token failover only:** Retrying after partial tokens have been sent would corrupt the SSE stream for the client.
- **Non-blocking telemetry channel:** Trades strict trace delivery during extreme broker outages for zero added tail latency on the inference hot path.
