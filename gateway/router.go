package main

import (
	"context"
	"log"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/adetuire/inference-mesh/gateway/gen/inferencev1"
)

// Worker tracks one Python gRPC backend replica.
type Worker struct {
	Addr     string
	Conn     *grpc.ClientConn
	Client   pb.InferenceServiceClient
	Inflight atomic.Int64 // Lock-free counter of active streams on this worker
	Healthy  atomic.Bool  // Updated by background HealthCheck and failover events
}

// Router picks the least-loaded healthy worker and monitors worker health.
type Router struct {
	workers []*Worker
	mu      sync.Mutex // Makes "find min inflight + increment" atomic so bursts spread evenly
}

func NewRouter(addrs []string) (*Router, error) {
	workers := make([]*Worker, 0, len(addrs))
	for _, addr := range addrs {
		conn, err := grpc.NewClient(
			addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			return nil, err
		}
		w := &Worker{
			Addr:   addr,
			Conn:   conn,
			Client: pb.NewInferenceServiceClient(conn),
		}
		w.Healthy.Store(true)
		workers = append(workers, w)
	}
	return &Router{workers: workers}, nil
}

// Pick selects the healthy, non-excluded worker with the lowest Inflight count
// and increments its counter immediately before returning (prevents thundering herd).
func (r *Router) Pick(exclude map[string]bool) *Worker {
	r.mu.Lock()
	defer r.mu.Unlock()

	var best *Worker
	minInflight := int64(math.MaxInt64)

	for _, w := range r.workers {
		if exclude[w.Addr] || !w.Healthy.Load() {
			continue
		}
		load := w.Inflight.Load()
		if load < minInflight {
			minInflight = load
			best = w
		}
	}

	if best != nil {
		best.Inflight.Add(1)
	}
	return best
}

// Release decrements the worker's active stream count once a request finishes.
func (r *Router) Release(w *Worker) {
	w.Inflight.Add(-1)
}

// StartHealthChecks polls every worker on a fixed interval to detect crashes and recoveries.
func (r *Router) StartHealthChecks(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.checkAll(ctx)
		}
	}
}

func (r *Router) checkAll(ctx context.Context) {
	for _, w := range r.workers {
		probeCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
		resp, err := w.Client.HealthCheck(probeCtx, &pb.HealthRequest{})
		cancel()

		isHealthy := err == nil && resp.GetHealthy()
		wasHealthy := w.Healthy.Swap(isHealthy)

		// Log only state transitions so logs stay clean
		if wasHealthy && !isHealthy {
			log.Printf("[Health] Worker %s is DOWN (%v)", w.Addr, err)
		} else if !wasHealthy && isHealthy {
			log.Printf("[Health] Worker %s RECOVERED (inflight=%d)", w.Addr, resp.GetInflightRequests())
		}
	}
}

func (r *Router) Close() {
	for _, w := range r.workers {
		_ = w.Conn.Close()
	}
}
