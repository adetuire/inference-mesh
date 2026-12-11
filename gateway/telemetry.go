package main

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// TraceEvent is published asynchronously to Kafka after each completed/aborted stream.
type TraceEvent struct {
	RequestID      string `json:"request_id"`
	TenantID       string `json:"tenant_id"`
	Model          string `json:"model"`
	WorkerAddr     string `json:"worker_addr"`
	Status         string `json:"status"`
	EndToEndMs     int64  `json:"end_to_end_ms"`
	WorkerTTFTMs   int64  `json:"worker_ttft_ms"`
	TotalLatencyMs int64  `json:"total_latency_ms"`
	OutputTokens   int32  `json:"output_tokens"`
}

// TelemetryPublisher decouples hot-path inference from cold-path Kafka/Postgres writes
// using a bounded buffered channel (backpressure protection).
type TelemetryPublisher struct {
	writer *kafka.Writer
	ch     chan TraceEvent
}

func NewTelemetryPublisher(broker, topic string, bufferSize int) *TelemetryPublisher {
	w := &kafka.Writer{
		Addr:                   kafka.TCP(broker),
		Topic:                  topic,
		AllowAutoTopicCreation: true,
		BatchTimeout:           100 * time.Millisecond,
	}
	return &TelemetryPublisher{
		writer: w,
		ch:     make(chan TraceEvent, bufferSize),
	}
}

// Publish is strictly non-blocking: if Kafka stalls and the buffer fills up,
// it drops the telemetry event rather than stalling user inference streams.
func (p *TelemetryPublisher) Publish(ev TraceEvent) {
	if p == nil {
		return
	}
	select {
	case p.ch <- ev:
	default:
		metricTelemetryDropped.Inc()
	}
}

// Start drains buffered trace events in a background goroutine and writes them to Redpanda.
func (p *TelemetryPublisher) Start(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-p.ch:
			payload, err := json.Marshal(ev)
			if err != nil {
				metricTelemetryDropped.Inc()
				continue
			}

			writeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			err = p.writer.WriteMessages(writeCtx, kafka.Message{
				Key:   []byte(ev.TenantID), // Partition by tenant so per-tenant events stay ordered
				Value: payload,
			})
			cancel()

			if err != nil {
				metricTelemetryDropped.Inc()
				log.Printf("[Telemetry] Kafka write failed (request_id=%s): %v", ev.RequestID, err)
			}
		}
	}
}

func (p *TelemetryPublisher) Close() {
	_ = p.writer.Close()
}
