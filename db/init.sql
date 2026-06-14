-- RTB System Database Schema

-- ─── Bid Logs ────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS bid_logs (
    id             BIGSERIAL PRIMARY KEY,
    timestamp      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    request_id     UUID NOT NULL,
    device_id      TEXT,
    app_id         TEXT,
    site_id        TEXT,
    ip             TEXT,
    ctr_score      FLOAT,
    fraud_score    FLOAT,
    decision       TEXT NOT NULL,   -- 'bid', 'no-bid', 'fraud-reject'
    reason         TEXT,
    bid_price      FLOAT,
    latency_ms     INT
);

CREATE INDEX IF NOT EXISTS idx_bid_logs_timestamp ON bid_logs (timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_bid_logs_ip        ON bid_logs (ip);
CREATE INDEX IF NOT EXISTS idx_bid_logs_decision  ON bid_logs (decision);
CREATE INDEX IF NOT EXISTS idx_bid_logs_app_id    ON bid_logs (app_id);

-- ─── Model Metrics ────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS model_metrics (
    id           BIGSERIAL PRIMARY KEY,
    timestamp    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    model_name   TEXT NOT NULL,
    metric_name  TEXT NOT NULL,
    metric_value FLOAT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_model_metrics_timestamp  ON model_metrics (timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_model_metrics_model_name ON model_metrics (model_name);

-- ─── Fraud Alerts ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS fraud_alerts (
    id          BIGSERIAL PRIMARY KEY,
    timestamp   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ip          TEXT,
    device_id   TEXT,
    fraud_score FLOAT NOT NULL,
    layer       TEXT NOT NULL,   -- 'rules', 'isolation_forest', 'lightgbm', 'ensemble'
    details     JSONB
);

CREATE INDEX IF NOT EXISTS idx_fraud_alerts_timestamp ON fraud_alerts (timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_fraud_alerts_ip        ON fraud_alerts (ip);
CREATE INDEX IF NOT EXISTS idx_fraud_alerts_layer     ON fraud_alerts (layer);

-- ─── Campaign Config (for bid price lookup) ───────────────────────────────────
CREATE TABLE IF NOT EXISTS campaigns (
    id           SERIAL PRIMARY KEY,
    campaign_id  TEXT UNIQUE NOT NULL,
    base_cpm     FLOAT NOT NULL DEFAULT 2.0,
    max_cpm      FLOAT NOT NULL DEFAULT 10.0,
    budget       FLOAT,
    active       BOOLEAN NOT NULL DEFAULT TRUE
);

-- Insert a default campaign
INSERT INTO campaigns (campaign_id, base_cpm, max_cpm, budget)
VALUES ('default', 2.0, 10.0, NULL)
ON CONFLICT (campaign_id) DO NOTHING;
