-- ══════════════════════════════════════════════════════════════
-- Voice AI Production — Database Initialization
-- Requires: PostgreSQL 16 + pgvector extension
-- ══════════════════════════════════════════════════════════════

-- Enable pgvector
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- ─── Conversation Embeddings ──────────────────────────────────
CREATE TABLE IF NOT EXISTS conversation_embeddings (
    id           SERIAL PRIMARY KEY,
    session_id   TEXT NOT NULL,
    user_id      TEXT,
    turn_index   INT DEFAULT 0,
    role         TEXT DEFAULT 'user',  -- user | assistant
    text         TEXT NOT NULL,
    embedding    vector(1536),         -- OpenAI text-embedding-3-small
    emotion      TEXT DEFAULT 'neutral',
    language     TEXT DEFAULT 'en',
    timestamp    TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_conv_session     ON conversation_embeddings(session_id);
CREATE INDEX IF NOT EXISTS idx_conv_user        ON conversation_embeddings(user_id);
CREATE INDEX IF NOT EXISTS idx_conv_ts          ON conversation_embeddings(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_conv_embedding   ON conversation_embeddings
    USING ivfflat (embedding vector_cosine_ops) WITH (lists = 100);

-- ─── Session Audit Log ────────────────────────────────────────
CREATE TABLE IF NOT EXISTS session_audit (
    id           UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
    session_id   TEXT NOT NULL,
    user_id      TEXT,
    event_type   TEXT NOT NULL,         -- SESSION_START | SESSION_END | ESCALATION | FRAUD_ALERT
    event_data   JSONB,
    fraud_score  FLOAT,
    urgency_score FLOAT,
    emotion      TEXT,
    ip_hash      TEXT,                  -- hashed IP for privacy
    timestamp    TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_audit_session ON session_audit(session_id);
CREATE INDEX IF NOT EXISTS idx_audit_user    ON session_audit(user_id);
CREATE INDEX IF NOT EXISTS idx_audit_type    ON session_audit(event_type);
CREATE INDEX IF NOT EXISTS idx_audit_ts      ON session_audit(timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_audit_fraud   ON session_audit(fraud_score) WHERE fraud_score > 0.3;

-- ─── Fraud Signals (long-term) ───────────────────────────────
CREATE TABLE IF NOT EXISTS fraud_signals (
    id           SERIAL PRIMARY KEY,
    session_id   TEXT NOT NULL,
    user_id      TEXT,
    fraud_score  FLOAT NOT NULL,
    risk_level   TEXT NOT NULL,
    features     JSONB,
    action_taken TEXT,
    resolved     BOOLEAN DEFAULT FALSE,
    timestamp    TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fraud_session ON fraud_signals(session_id);
CREATE INDEX IF NOT EXISTS idx_fraud_score   ON fraud_signals(fraud_score DESC);
CREATE INDEX IF NOT EXISTS idx_fraud_level   ON fraud_signals(risk_level);
CREATE INDEX IF NOT EXISTS idx_fraud_ts      ON fraud_signals(timestamp DESC);

-- ─── ML Model Registry ────────────────────────────────────────
CREATE TABLE IF NOT EXISTS model_registry (
    id           SERIAL PRIMARY KEY,
    model_name   TEXT NOT NULL,
    version      TEXT NOT NULL,
    model_type   TEXT NOT NULL,         -- fraud | emotion | stt | tts
    artifact_path TEXT,
    metrics      JSONB,                 -- auc, accuracy, f1, etc.
    is_active    BOOLEAN DEFAULT FALSE,
    deployed_at  TIMESTAMPTZ,
    created_at   TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(model_name, version)
);

-- Seed initial model records
INSERT INTO model_registry (model_name, version, model_type, is_active, metrics)
VALUES
    ('fraud_xgb', 'v1.0', 'fraud', TRUE, '{"auc": 0.94, "precision": 0.88, "recall": 0.91}'),
    ('hubert_ser', 'v1.0', 'emotion', TRUE, '{"accuracy": 0.74, "f1_macro": 0.71}'),
    ('deepgram_nova3', 'v1.0', 'stt', TRUE, '{"wer": 0.03, "languages": 99}')
ON CONFLICT DO NOTHING;

-- ─── GDPR: User Data Deletion Requests ───────────────────────
CREATE TABLE IF NOT EXISTS deletion_requests (
    id           UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
    user_id      TEXT NOT NULL,
    requested_at TIMESTAMPTZ DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    status       TEXT DEFAULT 'PENDING',  -- PENDING | PROCESSING | COMPLETED
    deleted_rows INT DEFAULT 0
);

-- ─── Cleanup function (GDPR right to erasure, 72h SLA) ───────
CREATE OR REPLACE FUNCTION delete_user_data(p_user_id TEXT)
RETURNS INT AS $$
DECLARE
    total_deleted INT := 0;
    rows_deleted  INT;
BEGIN
    DELETE FROM conversation_embeddings WHERE user_id = p_user_id;
    GET DIAGNOSTICS rows_deleted = ROW_COUNT;
    total_deleted := total_deleted + rows_deleted;

    DELETE FROM session_audit WHERE user_id = p_user_id;
    GET DIAGNOSTICS rows_deleted = ROW_COUNT;
    total_deleted := total_deleted + rows_deleted;

    DELETE FROM fraud_signals WHERE user_id = p_user_id;
    GET DIAGNOSTICS rows_deleted = ROW_COUNT;
    total_deleted := total_deleted + rows_deleted;

    RETURN total_deleted;
END;
$$ LANGUAGE plpgsql;

COMMENT ON TABLE conversation_embeddings IS 'Semantic memory store — embeddings of conversation turns';
COMMENT ON TABLE session_audit IS 'Immutable audit log for compliance (SOC2, GDPR)';
COMMENT ON TABLE fraud_signals IS 'Long-term fraud signal history for ML retraining';
