package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	pb "github.com/adetuire/inference-mesh/gateway/gen/inferencev1"
)

type Gateway struct {
	router    *Router
	limiter   RateLimiter
	telemetry *TelemetryPublisher
}

type GenerateRequest struct {
	Model     string `json:"model"`
	Prompt    string `json:"prompt"`
	MaxTokens int32  `json:"max_tokens"`
}

func (g *Gateway) handleGenerate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	defer r.Body.Close()

	tenantID := r.Header.Get("X-Tenant-ID")
	if tenantID == "" {
		tenantID = "anonymous"
	}
	if allowed, retryAfter := g.limiter.Allow(r.Context(), tenantID); !allowed {
		metricRequests.WithLabelValues("rate_limited").Inc()
		w.Header().Set("Retry-After", fmt.Sprintf("%d", max(1, int(retryAfter.Seconds()))))
		http.Error(w, "Rate limit exceeded", http.StatusTooManyRequests)
		return
	}

	var body GenerateRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "Invalid JSON body: "+err.Error(), http.StatusBadRequest)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	startTime := time.Now()
	requestID := fmt.Sprintf("req-%d", startTime.UnixNano())
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	exclude := make(map[string]bool)
	var worker *Worker
	var stream pb.InferenceService_GenerateClient
	var firstChunk *pb.ChunkMessage

	// --- Phase 1: Pre-first-token failover loop ---
	for {
		if ctx.Err() != nil {
			metricRequests.WithLabelValues("client_cancelled").Inc()
			return
		}

		worker = g.router.Pick(exclude)
		if worker == nil {
			metricRequests.WithLabelValues("no_workers").Inc()
			http.Error(w, "No healthy inference workers available", http.StatusServiceUnavailable)
			return
		}

		var err error
		stream, err = worker.Client.Generate(ctx, &pb.GenerateRequest{
			RequestId: requestID,
			Model:     body.Model,
			Prompt:    body.Prompt,
			MaxTokens: body.MaxTokens,
		})
		if err != nil {
			g.router.Release(worker)
			if ctx.Err() != nil {
				metricRequests.WithLabelValues("client_cancelled").Inc()
				return
			}
			metricFailovers.Inc()
			log.Printf("[%s][Failover] Worker %s failed to open stream (%v), retrying...", requestID, worker.Addr, err)
			worker.Healthy.Store(false)
			exclude[worker.Addr] = true
			continue
		}

		firstChunk, err = stream.Recv()
		if err != nil {
			g.router.Release(worker)
			if ctx.Err() != nil {
				metricRequests.WithLabelValues("client_cancelled").Inc()
				return
			}
			metricFailovers.Inc()
			log.Printf("[%s][Failover] Worker %s failed before token #1 (%v), retrying...", requestID, worker.Addr, err)
			worker.Healthy.Store(false)
			exclude[worker.Addr] = true
			continue
		}

		defer g.router.Release(worker)
		break
	}

	// --- Phase 2: Commit SSE headers & record TTFT metrics ---
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ttft := time.Since(startTime)
	metricEndToEndTTFT.Observe(ttft.Seconds())
	metricWorkerTTFT.Observe(float64(firstChunk.WorkerTtftMs) / 1000.0)

	log.Printf(
		"[%s] tenant=%s worker=%s | End-to-end TTFT: %dms (Python: %dms)",
		requestID, tenantID, worker.Addr, ttft.Milliseconds(), firstChunk.WorkerTtftMs,
	)

	fmt.Fprintf(w, "data: %s\n\n", firstChunk.Token)
	flusher.Flush()
	outputTokens := int32(1)

	// --- Phase 3: Stream remaining tokens ---
	finalStatus := "ok"
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			metricRequests.WithLabelValues("ok").Inc()
			break
		}
		if err != nil {
			if ctx.Err() == nil {
				worker.Healthy.Store(false)
				finalStatus = "worker_error"
				metricRequests.WithLabelValues("worker_error").Inc()
			} else {
				finalStatus = "client_cancelled"
				metricRequests.WithLabelValues("client_cancelled").Inc()
			}
			log.Printf("[%s][%s] Mid-stream error: %v", requestID, worker.Addr, err)
			break
		}

		outputTokens++
		fmt.Fprintf(w, "data: %s\n\n", chunk.Token)
		flusher.Flush()
	}

	// Non-blocking async telemetry publish (adds 0ms to client stream)
	g.telemetry.Publish(TraceEvent{
		RequestID:      requestID,
		TenantID:       tenantID,
		Model:          body.Model,
		WorkerAddr:     worker.Addr,
		Status:         finalStatus,
		EndToEndMs:     ttft.Milliseconds(),
		WorkerTTFTMs:   firstChunk.WorkerTtftMs,
		TotalLatencyMs: time.Since(startTime).Milliseconds(),
		OutputTokens:   outputTokens,
	})
}

func main() {
	appCtx, appCancel := context.WithCancel(context.Background())
	defer appCancel()

	workerAddrs := []string{"localhost:50051", "localhost:50052"}
	if envWorkers := os.Getenv("WORKER_ADDRS"); envWorkers != "" {
		workerAddrs = strings.Split(envWorkers, ",")
	}
	router, err := NewRouter(workerAddrs)
	if err != nil {
		log.Fatalf("Failed to initialize router: %v", err)
	}
	defer router.Close()

	go router.StartHealthChecks(appCtx, 3*time.Second)

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}
	limiter := NewRedisLimiter(redisAddr, 5, 30*time.Second)

	kafkaBroker := os.Getenv("KAFKA_BROKER")
	if kafkaBroker == "" {
		kafkaBroker = "localhost:19092"
	}
	telemetry := NewTelemetryPublisher(kafkaBroker, "inference.traces", 1024)
	defer telemetry.Close()
	go telemetry.Start(appCtx)

	gateway := &Gateway{router: router, limiter: limiter, telemetry: telemetry}
	http.HandleFunc("/generate", gateway.handleGenerate)
	http.Handle("/metrics", promhttp.Handler())

	log.Printf("Go gateway listening on :8080 (workers: %v, redis: %s, kafka: %s)", workerAddrs, redisAddr, kafkaBroker)
	if err := http.ListenAndServe(":8080", nil); err != nil {
		log.Fatalf("HTTP server failed: %v", err)
	}
}
