package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	pb "github.com/adetuire/inference-mesh/gateway/gen/inferencev1"
)

type Gateway struct {
	router *Router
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
	var firstChunk *pb.ChunkMessage // Matches message ChunkMessage in .proto

	// --- Phase 1: Pre-first-token failover loop (safe to retry silently) ---
	for {
		// Stop retrying if the client disconnected OR the 30s timeout expired
		if ctx.Err() != nil {
			return
		}

		worker = g.router.Pick(exclude)
		if worker == nil {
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
				return
			}
			log.Printf("[%s][Failover] Worker %s failed to open stream (%v), retrying...", requestID, worker.Addr, err)
			worker.Healthy.Store(false)
			exclude[worker.Addr] = true
			continue
		}

		// Wait for token #1 before committing SSE headers so we can still failover or return 503
		firstChunk, err = stream.Recv()
		if err != nil {
			g.router.Release(worker)
			if ctx.Err() != nil {
				return
			}
			log.Printf("[%s][Failover] Worker %s failed before token #1 (%v), retrying...", requestID, worker.Addr, err)
			worker.Healthy.Store(false)
			exclude[worker.Addr] = true
			continue
		}

		// Token #1 succeeded—commit to this worker and guarantee Release() on exit
		defer g.router.Release(worker)
		break
	}

	// --- Phase 2: Commit SSE headers & flush token #1 ---
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ttftMs := time.Since(startTime).Milliseconds()
	log.Printf(
		"[%s] Routed to %s | End-to-end TTFT: %dms (Python reported: %dms)",
		requestID, worker.Addr, ttftMs, firstChunk.WorkerTtftMs,
	)

	fmt.Fprintf(w, "data: %s\n\n", firstChunk.Token)
	flusher.Flush()

	// --- Phase 3: Stream remaining tokens (never silently retry mid-stream) ---
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			// If the client didn't cancel, the worker itself failed—mark it unhealthy immediately
			if ctx.Err() == nil {
				worker.Healthy.Store(false)
			}
			log.Printf("[%s][%s] Mid-stream error (no retry): %v", requestID, worker.Addr, err)
			return
		}

		fmt.Fprintf(w, "data: %s\n\n", chunk.Token)
		flusher.Flush()
	}
}

func main() {
	appCtx, appCancel := context.WithCancel(context.Background())
	defer appCancel()

	workerAddrs := []string{"localhost:50051", "localhost:50052"}

	router, err := NewRouter(workerAddrs)
	if err != nil {
		log.Fatalf("Failed to initialize router: %v", err)
	}
	defer router.Close()

	// Poll worker HealthCheck() in the background every 3 seconds
	go router.StartHealthChecks(appCtx, 3*time.Second)

	gateway := &Gateway{router: router}
	http.HandleFunc("/generate", gateway.handleGenerate)

	log.Printf("Go gateway listening on :8080 (workers: %v)", workerAddrs)
	if err := http.ListenAndServe(":8080", nil); err != nil {
		log.Fatalf("HTTP server failed: %v", err)
	}
}
