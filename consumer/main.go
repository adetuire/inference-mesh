package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/segmentio/kafka-go"
)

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

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://inference:inference_dev@localhost:5432/inference_mesh"
	}
	kafkaBroker := os.Getenv("KAFKA_BROKER")
	if kafkaBroker == "" {
		kafkaBroker = "localhost:19092"
	}

	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		log.Fatalf("[Consumer] Failed to connect to PostgreSQL: %v", err)
	}
	defer conn.Close(context.Background())

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{kafkaBroker},
		Topic:    "inference.traces",
		GroupID:  "telemetry-postgres-writer",
		MinBytes: 1,
		MaxBytes: 10e6,
		MaxWait:  500 * time.Millisecond,
	})
	defer reader.Close()

	log.Printf("[Consumer] Listening on Kafka topic 'inference.traces' (%s) -> PostgreSQL", kafkaBroker)

	const insertSQL = `
		INSERT INTO inference_traces
			(request_id, tenant_id, model, worker_addr, status, end_to_end_ms, worker_ttft_ms, total_latency_ms, output_tokens)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (request_id) DO NOTHING
	`

	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Println("[Consumer] Shutting down cleanly...")
				return
			}
			log.Printf("[Consumer] Kafka read error: %v", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}

		var ev TraceEvent
		if err := json.Unmarshal(msg.Value, &ev); err != nil {
			log.Printf("[Consumer] Skipping malformed event: %v", err)
			continue
		}

		// Idempotent insert: safe even if Kafka redelivers a message after a consumer restart
		if _, err := conn.Exec(
			ctx, insertSQL,
			ev.RequestID, ev.TenantID, ev.Model, ev.WorkerAddr, ev.Status,
			ev.EndToEndMs, ev.WorkerTTFTMs, ev.TotalLatencyMs, ev.OutputTokens,
		); err != nil {
			log.Printf("[Consumer] PostgreSQL insert failed (request_id=%s): %v", ev.RequestID, err)
			continue
		}

		log.Printf(
			"[Consumer] Stored request_id=%s tenant=%s status=%s ttft=%dms tokens=%d",
			ev.RequestID, ev.TenantID, ev.Status, ev.EndToEndMs, ev.OutputTokens,
		)
	}
}
