CREATE TABLE control.data_publication (
    publication_id uuid PRIMARY KEY,
    dataset text NOT NULL,
    batch_id uuid NOT NULL REFERENCES control.data_batch,
    target_type text NOT NULL,
    target_ref text NOT NULL,
    manifest_sha256 bytea NOT NULL CHECK (octet_length(manifest_sha256) = 32),
    status text NOT NULL,
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (dataset, batch_id, target_type)
);

CREATE TABLE control.metadata_outbox (
    event_id uuid PRIMARY KEY,
    entity_key text NOT NULL,
    event_type text NOT NULL,
    payload jsonb NOT NULL CHECK (octet_length(payload::text) <= 8192),
    status text NOT NULL DEFAULT 'PENDING',
    retry_count integer NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    next_retry_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_error text
);

CREATE INDEX pending_metadata ON control.metadata_outbox(next_retry_at)
    WHERE status IN ('PENDING','RETRY');

CREATE TABLE control.extraction_window (
    batch_id uuid PRIMARY KEY REFERENCES control.data_batch,
    pipeline_id text NOT NULL,
    source_id text NOT NULL,
    run_id text NOT NULL,
    seed_id text NOT NULL,
    checkpoint_version bigint NOT NULL CHECK (checkpoint_version >= 0),
    lower_bound timestamptz,
    upper_bound timestamptz NOT NULL,
    UNIQUE(pipeline_id, source_id, run_id),
    CHECK (lower_bound < upper_bound)
);

ALTER TABLE control.data_batch ADD COLUMN lease_owner text;

CREATE TABLE control.source_ingestion_observation (
    observation_id uuid PRIMARY KEY,
    batch_id uuid NOT NULL REFERENCES control.data_batch,
    attempt_id uuid NOT NULL,
    route text NOT NULL,
    generation bigint NOT NULL,
    started_at timestamptz NOT NULL,
    finished_at timestamptz NOT NULL CHECK (finished_at >= started_at),
    record_count bigint NOT NULL CHECK (record_count >= 0),
    page_count integer NOT NULL CHECK (page_count > 0),
    retry_count integer NOT NULL CHECK (retry_count >= 0),
    UNIQUE (batch_id,attempt_id,route)
);
