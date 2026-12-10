package main

import (
	"sync"
	"testing"
)

// Helper that creates a Router with 2 in-memory workers (no live Python servers needed)
func newTestRouter() *Router {
	w1 := &Worker{Addr: "localhost:50051"}
	w1.Healthy.Store(true)
	w2 := &Worker{Addr: "localhost:50052"}
	w2.Healthy.Store(true)
	return &Router{workers: []*Worker{w1, w2}}
}

// Verifies least-in-flight load spreading and proper Release() decrements
func TestPickLeastInflight(t *testing.T) {
	r := newTestRouter()

	first := r.Pick(nil)
	if first == nil || first.Addr != "localhost:50051" {
		t.Fatalf("expected localhost:50051, got %v", first)
	}

	// Second concurrent pick must go to the idle worker (50052)
	second := r.Pick(nil)
	if second == nil || second.Addr != "localhost:50052" {
		t.Fatalf("expected localhost:50052, got %v", second)
	}

	// Release 50051 (inflight=0) while 50052 is still busy (inflight=1)
	r.Release(first)

	third := r.Pick(nil)
	if third == nil || third.Addr != "localhost:50051" {
		t.Fatalf("expected localhost:50051 after release, got %v", third)
	}
}

// Verifies unhealthy and excluded workers are skipped, returning nil if none remain
func TestPickSkipsUnhealthyAndExcluded(t *testing.T) {
	r := newTestRouter()
	r.workers[0].Healthy.Store(false) // Mark 50051 unhealthy

	picked := r.Pick(nil)
	if picked == nil || picked.Addr != "localhost:50052" {
		t.Fatalf("expected healthy worker localhost:50052, got %v", picked)
	}
	r.Release(picked)

	// Excluding the only remaining healthy worker should return nil (triggers HTTP 503)
	none := r.Pick(map[string]bool{"localhost:50052": true})
	if none != nil {
		t.Fatalf("expected nil when no workers available, got %v", none.Addr)
	}
}

// Stress-tests concurrent Pick/Release calls under `go test -race` to prove zero data races
func TestPickConcurrentNoRace(t *testing.T) {
	r := newTestRouter()
	var wg sync.WaitGroup

	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				w := r.Pick(nil)
				if w != nil {
					r.Release(w)
				}
			}
		}()
	}
	wg.Wait()

	// Every Pick must have been matched by a Release (zero leaked inflight slots)
	for _, w := range r.workers {
		if got := w.Inflight.Load(); got != 0 {
			t.Fatalf("worker %s leaked inflight count: got %d, want 0", w.Addr, got)
		}
	}
}
