-- An incident represents one occurrence of an alert. The Kafka incident key
-- includes the alert fingerprint and starting time, so a later occurrence of
-- the same alert becomes a new incident.
CREATE TABLE incidents (
    incident_key UUID PRIMARY KEY,
    source TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    alert_name TEXT,
    service TEXT,
    severity TEXT,
    environment TEXT,
    alert_status TEXT NOT NULL CHECK (alert_status IN ('firing', 'resolved')),
    summary TEXT,
    description TEXT,
    labels JSONB NOT NULL,
    annotations JSONB NOT NULL,
    generator_url TEXT NOT NULL,
    starts_at TIMESTAMPTZ NOT NULL,
    resolved_at TIMESTAMPTZ,
    first_received_at TIMESTAMPTZ NOT NULL,
    last_received_at TIMESTAMPTZ NOT NULL,

    -- Investigation and remediation data will be filled by later agents.
    -- Keep the investigation state separate from the monitoring alert status.
    investigation_status TEXT NOT NULL DEFAULT 'pending',
    root_cause TEXT,
    recommended_fix TEXT,
    applied_fix TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX incidents_service_started_idx ON incidents (service, starts_at DESC);

-- The alert history preserves one normalized event for each logical lifecycle
-- transition. The event ID is stable across webhook and Kafka retries, so
-- replaying a message cannot create another history row for the same event.
CREATE TABLE incident_alert_events (
    event_id UUID PRIMARY KEY,
    incident_key UUID NOT NULL REFERENCES incidents (incident_key),
    alert_status TEXT NOT NULL CHECK (alert_status IN ('firing', 'resolved')),
    received_at TIMESTAMPTZ NOT NULL,
    kafka_topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    payload JSONB NOT NULL,
    stored_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX incident_alert_events_incident_idx
    ON incident_alert_events (incident_key, received_at);
