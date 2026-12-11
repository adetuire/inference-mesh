# Architecture Notes

A few specific design choices, bugs, and trade-offs from building Inference-Mesh.

## 1. Measuring TTFT without clock skew
Early on I thought about sending a worker start timestamp back to the gateway and subtracting it from the gateway's receive time. That breaks as soon as two machines have even a few milliseconds of NTP clock drift. Instead, each process measures its own duration with a monotonic clock:
* The Go gateway measures end-to-end TTFT using `time.Since(startTime)`.
* The Python worker measures model-only TTFT using `time.perf_counter()` and sends back an integer millisecond count (`worker_ttft_ms`).

Across 250 benchmark requests, Prometheus recorded `26.61s` total end-to-end TTFT versus `26.20s` total worker TTFT, which works out to **1.6 ms** of average overhead for the Go router, Redis Lua check, and gRPC hop combined.

## 2. Tracking in-flight load locally in the router
Polling every worker's `HealthCheck` RPC before each request would add extra round trips and create a thundering herd when bursts arrive at the same millisecond. Instead, the Go router keeps an `atomic.Int64` counter per worker and picks the lowest-load worker while incrementing its counter inside a single mutex critical section. A background goroutine polls `HealthCheck` every 3 seconds just to mark crashed workers down and bring restarted ones back.

## 3. When to retry a failed stream
* **Before the first token:** The gateway has not committed SSE headers yet, so if a worker fails to open the stream or dies before chunk 1, the gateway marks it unhealthy and retries on another worker.
* **After the first token:** Retrying silently would send duplicated partial text to the client. Once chunk 1 is flushed, any worker error marks the worker unhealthy and closes the stream.

## 4. Python `GeneratorExit` on client disconnect
When a `curl` client hits `Ctrl+C`, Go cancels `r.Context()`, which sends an HTTP/2 `RST_STREAM` to Python. At first, my `if not context.is_active():` check never fired on disconnects because Python gRPC closes the generator by raising `GeneratorExit` right at the `yield` line. Wrapping the loop in `try ... finally:` fixed it so `self._inflight` always decrements back to 0.

## 5. Atomic Redis rate limiting and fail-open fallback
Calling `INCR` and `EXPIRE` as two separate Redis commands can leave a key with no TTL if the gateway crashes between them. `gateway/ratelimit.go` runs `INCR`, `PEXPIRE`, and `PTTL` inside one server-side Lua script with a 200 ms timeout. If Redis is down or slow, the gateway logs the error, increments `inference_redis_fallback_total`, and falls back to an in-memory per-tenant token bucket so inference stays up.

## 6. The 1-token lookahead trade-off
Because a real LLM stream does not know its total length up front, `worker/server.py` buffers one token ahead (`prev` and `nxt`) so it can set `is_final=True` on the actual last token. In the mock benchmark (50 ms per token), that doubled reported worker TTFT from ~50 ms to ~105 ms. On the 4-bit MLX model it adds roughly 10 ms; if raw TTFT mattered more than marking the final token inline, I would emit a trailing empty sentinel chunk instead.
