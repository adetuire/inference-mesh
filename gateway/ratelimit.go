package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/time/rate"
)

// RateLimiter abstracts local vs. distributed (Redis) rate limiting.
type RateLimiter interface {
	Allow(ctx context.Context, tenantID string) (allowed bool, retryAfter time.Duration)
}

// MemoryLimiter is a thread-safe per-tenant token bucket used both for unit tests
// and as a fail-open fallback when Redis is unavailable.
type MemoryLimiter struct {
	mu       sync.Mutex
	limiters map[string]*rate.Limiter
	limit    int
	window   time.Duration
}

func NewMemoryLimiter(limit int, window time.Duration) *MemoryLimiter {
	return &MemoryLimiter{
		limiters: make(map[string]*rate.Limiter),
		limit:    limit,
		window:   window,
	}
}

func (m *MemoryLimiter) Allow(_ context.Context, tenantID string) (bool, time.Duration) {
	m.mu.Lock()
	lim, exists := m.limiters[tenantID]
	if !exists {
		// Refill tokens steadily across the window, allowing bursts up to `limit`
		lim = rate.NewLimiter(rate.Every(m.window/time.Duration(m.limit)), m.limit)
		m.limiters[tenantID] = lim
	}
	m.mu.Unlock()

	if lim.Allow() {
		return true, 0
	}
	return false, m.window / time.Duration(m.limit)
}

// Atomic Redis Lua script: INCR + PEXPIRE in one server-side step so a crash
// between commands can never leave a tenant key stuck without an expiration.
var redisRateLimitScript = redis.NewScript(`
local current = redis.call("INCR", KEYS[1])
if current == 1 then
    redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
local pttl = redis.call("PTTL", KEYS[1])
return {current, pttl}
`)

// RedisLimiter enforces distributed per-tenant limits across gateway replicas
// and fails open to MemoryLimiter if Redis times out or goes down.
type RedisLimiter struct {
	client   *redis.Client
	fallback *MemoryLimiter
	limit    int
	window   time.Duration
}

func NewRedisLimiter(addr string, limit int, window time.Duration) *RedisLimiter {
	client := redis.NewClient(&redis.Options{
		Addr:         addr,
		DialTimeout:  200 * time.Millisecond,
		ReadTimeout:  200 * time.Millisecond,
		WriteTimeout: 200 * time.Millisecond,
	})
	return &RedisLimiter{
		client:   client,
		fallback: NewMemoryLimiter(limit, window),
		limit:    limit,
		window:   window,
	}
}

func (r *RedisLimiter) Allow(ctx context.Context, tenantID string) (bool, time.Duration) {
	redisCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()

	key := fmt.Sprintf("ratelimit:%s", tenantID)
	res, err := redisRateLimitScript.Run(
		redisCtx, r.client, []string{key}, r.limit, r.window.Milliseconds(),
	).Slice()
	if err != nil {
		// Fail open: keep inference serving while alerting via Prometheus
		metricRedisFallback.Inc()
		log.Printf("[RateLimit] Redis error (%v); failing open to local limiter", err)
		return r.fallback.Allow(ctx, tenantID)
	}

	count := res[0].(int64)
	pttlMs := res[1].(int64)
	if count > int64(r.limit) {
		return false, time.Duration(max(pttlMs, 1000)) * time.Millisecond
	}
	return true, 0
}
