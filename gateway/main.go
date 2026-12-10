package main // Executable Go programs always use package main

import (
	"context"       // Carries deadlines and cancellation signals across calls
	"encoding/json" // Decodes incoming HTTP JSON bodies into Go structs
	"fmt"
	"io"       // Provides io.EOF to detect clean end-of-stream
	"log"      // Timestamped server logging
	"net/http" // Go's built-in production-grade HTTP server
	"time"     // Monotonic durations (time.Since) and timeouts

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	// Your compiled Protobuf/gRPC package (aliased as `pb` for brevity)
	pb "github.com/adetuire/inference-mesh/gateway/gen/inferencev1"
)

// Gateway holds shared dependencies. A gRPC client in Go is safe for
// concurrent use across thousands of goroutines (no lock needed).
type Gateway struct {
	client pb.InferenceServiceClient
}

// GenerateRequest maps incoming JSON keys to exported (capitalized) Go fields.
type GenerateRequest struct {
	Model     string `json:"model"`
	Prompt    string `json:"prompt"`
	MaxTokens int32  `json:"max_tokens"`
}

// (g *Gateway) attaches this method to Gateway (like `self` in Python).
// Go automatically spawns a separate goroutine for every incoming HTTP request.
func (g *Gateway) handleGenerate(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	defer r.Body.Close() // `defer` guarantees cleanup runs when this function exits

	// 1. Decode incoming JSON body into a local variable (thread-safe per request)
	var body GenerateRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "Invalid JSON body: "+err.Error(), http.StatusBadRequest)
		return
	}

	// Type assertion: check whether w implements http.Flusher so we can push SSE chunks live
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	// 2. Context propagation + timeout:
	// Wrapping r.Context() means if curl disconnects OR 30s passes, ctx cancels automatically.
	startTime := time.Now()
	requestID := fmt.Sprintf("req-%d", startTime.UnixNano())
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel() // Always cancel derived contexts to avoid timer/goroutine leaks

	// 3. Open the gRPC server-streaming call to the Python worker
	stream, err := g.client.Generate(ctx, &pb.GenerateRequest{
		RequestId: requestID,
		Model:     body.Model,
		Prompt:    body.Prompt,
		MaxTokens: body.MaxTokens,
	})
	if err != nil {
		http.Error(w, "Failed to start gRPC stream: "+err.Error(), http.StatusBadGateway)
		return
	}

	// 4. Set Server-Sent Events (SSE) headers before writing any response bytes
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	// 5. Read tokens from Python over gRPC and flush each one immediately over HTTP
	firstChunk := true
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			break // Normal end of stream
		}
		if err != nil {
			// Fires on client disconnect (Ctrl+C), 30s timeout, or Python worker crash
			log.Printf("[%s] Stream ended with error: %v", requestID, err)
			return
		}

		// Measure end-to-end TTFT on this machine (no cross-machine clock skew)
		if firstChunk {
			ttftMs := time.Since(startTime).Milliseconds()
			log.Printf(
				"[%s] End-to-end TTFT: %dms (Python worker reported: %dms)",
				requestID, ttftMs, chunk.WorkerTtftMs,
			)
			firstChunk = false
		}

		// SSE wire format requires `data: <payload>\n\n`; Flush forces immediate TCP send
		fmt.Fprintf(w, "data: %s\n\n", chunk.Token)
		flusher.Flush()
	}
}

func main() {
	// Open one persistent HTTP/2 channel to the Python worker (multiplexes all RPCs)
	conn, err := grpc.NewClient(
		"localhost:50051",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		log.Fatalf("Failed to create gRPC client: %v", err)
	}
	defer conn.Close()

	gateway := &Gateway{
		client: pb.NewInferenceServiceClient(conn),
	}

	// Register the HTTP route and start listening on port 8080
	http.HandleFunc("/generate", gateway.handleGenerate)

	log.Println("Go gateway listening on :8080")
	if err := http.ListenAndServe(":8080", nil); err != nil {
		log.Fatalf("HTTP server failed: %v", err)
	}
}
