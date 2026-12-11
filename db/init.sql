CREATE TABLE IF NOT EXISTS inference_traces (
    request_id       TEXT PRIMARY KEY,
    tenant_id        TEXT NOT NULL,
    model            TEXT NOT NULL,
    worker_addr      TEXT NOT NULL,
    status           TEXT NOT NULL,
    end_to_end_ms    INT NOT NULL,
    worker_ttft_ms   INT NOT NULL,
    total_latency_ms INT NOT NULL,
    output_tokens    INT NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_traces_tenant_time
    ON inference_traces (tenant_id, created_at DESC);
