-- Table des mesures IoT
CREATE TABLE IF NOT EXISTS telemetry (
    id BIGSERIAL PRIMARY KEY,
    device_id VARCHAR(100) NOT NULL,
    temperature DOUBLE PRECISION NOT NULL,
    humidity DOUBLE PRECISION NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Table des alertes (Alert Consumer)
CREATE TABLE IF NOT EXISTS alerts (
    id BIGSERIAL PRIMARY KEY,
    device_id VARCHAR(100) NOT NULL,
    alert_type VARCHAR(20) NOT NULL
        CHECK (alert_type IN ('TEMPERATURE', 'HUMIDITY')),
    severity VARCHAR(10) NOT NULL
        CHECK (severity IN ('WARNING', 'CRITICAL')),
    value DOUBLE PRECISION NOT NULL,
    threshold DOUBLE PRECISION NOT NULL,
    message TEXT NOT NULL,
    status VARCHAR(10) NOT NULL DEFAULT 'ACTIVE'
        CHECK (status IN ('ACTIVE', 'RESOLVED')),
    recorded_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at TIMESTAMPTZ
);

-- Empêcher plusieurs alertes actives du même type
-- pour un même équipement
CREATE UNIQUE INDEX IF NOT EXISTS idx_active_alert
ON alerts (device_id, alert_type)
WHERE status = 'ACTIVE';

-- Gestion des messages Kafka déjà traités
-- Idempotence du Alert Consumer
CREATE TABLE IF NOT EXISTS alert_processed_messages (
    topic VARCHAR(255) NOT NULL,
    partition_id INTEGER NOT NULL,
    message_offset BIGINT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (
        topic,
        partition_id,
        message_offset
    )
);
-- Table Transactional Outbox
CREATE TABLE IF NOT EXISTS notification_outbox (
    event_id UUID PRIMARY KEY,
    alert_id BIGINT NOT NULL REFERENCES alerts(id),
    payload JSONB NOT NULL,

    status VARCHAR(10) NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'PUBLISHED')),

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ
);

-- Index pour rechercher rapidement les notifications en attente
CREATE INDEX IF NOT EXISTS idx_outbox_pending
ON notification_outbox (created_at)
WHERE status = 'PENDING';


-- Historique des notifications email
CREATE TABLE IF NOT EXISTS notification_history (
    event_id UUID PRIMARY KEY,

    status VARCHAR(10) NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'SENT', 'FAILED')),

    attempts INTEGER NOT NULL DEFAULT 0
        CHECK (attempts >= 0),

    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    sent_at TIMESTAMPTZ
);