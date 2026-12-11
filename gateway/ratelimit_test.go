package main

import (
	"context"
	"testing"
	"time"
)

func TestMemoryLimiterPerTenant(t *testing.T) {
	lim := NewMemoryLimiter(2, 10*time.Second)
	ctx := context.Background()

	// Tenant A gets 2 allowed requests, 3rd must be rejected
	if ok, _ := lim.Allow(ctx, "tenant-a"); !ok {
		t.Fatal("expected request 1 for tenant-a to be allowed")
	}
	if ok, _ := lim.Allow(ctx, "tenant-a"); !ok {
		t.Fatal("expected request 2 for tenant-a to be allowed")
	}
	if ok, retry := lim.Allow(ctx, "tenant-a"); ok || retry <= 0 {
		t.Fatalf("expected request 3 for tenant-a to be rejected with retryAfter > 0, got ok=%v retry=%v", ok, retry)
	}

	// Tenant B has its own isolated bucket and must still be allowed
	if ok, _ := lim.Allow(ctx, "tenant-b"); !ok {
		t.Fatal("expected request 1 for tenant-b to be allowed")
	}
}
