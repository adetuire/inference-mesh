package main

import "github.com/prometheus/client_golang/prometheus"

// Prometheus metrics exposed at GET /metrics for Grafana p50/p95/p99 dashboards
var (
	metricEndToEndTTFT = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "inference_ttft_seconds",
		Help:    "End-to-end Time to First Token measured by the Go gateway.",
		Buckets: []float64{0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0},
	})

	metricWorkerTTFT = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "inference_worker_ttft_seconds",
		Help:    "Model-only Time to First Token reported by the Python worker.",
		Buckets: []float64{0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0},
	})

	metricRequests = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "inference_requests_total",
		Help: "Total inference requests partitioned by final status.",
	}, []string{"status"})

	metricFailovers = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "inference_failovers_total",
		Help: "Total pre-first-token worker failovers triggered by the router.",
	})

	metricRedisFallback = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "inference_redis_fallback_total",
		Help: "Total rate-limit checks that failed open to the local memory limiter.",
	})

	metricTelemetryDropped = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "inference_telemetry_dropped_total",
		Help: "Total trace events dropped because the async telemetry buffer was full or Kafka failed.",
	})
)

func init() {
	prometheus.MustRegister(
		metricEndToEndTTFT,
		metricWorkerTTFT,
		metricRequests,
		metricFailovers,
		metricRedisFallback,
		metricTelemetryDropped,
	)
}
