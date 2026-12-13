-- P04 y P05 comparten un único cursor. Los resultados de backfill no se mezclan con él.
CREATE TABLE control.poll_version (
    source text NOT NULL,
    entity text NOT NULL,
    entity_key text NOT NULL,
    version bigint NOT NULL CHECK (version>0),
    batch_id uuid NOT NULL REFERENCES control.data_batch,
    PRIMARY KEY (source,entity,entity_key,version)
);
CREATE TABLE control.poll_history (
    batch_id uuid PRIMARY KEY REFERENCES control.data_batch,
    interval_start timestamptz,
    interval_end timestamptz,
    mode text NOT NULL CHECK(mode IN ('full','snapshot','incremental')),
    outcome text NOT NULL CHECK(outcome IN ('SUCCESS','NO_NEW_DATA')),
    confirmed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (interval_end>interval_start)
);
CREATE TABLE control.replay_input (
    request_id uuid NOT NULL,
    interval_start timestamptz NOT NULL,
    interval_end timestamptz NOT NULL CHECK(interval_end>interval_start),
    batch_id uuid NOT NULL REFERENCES control.poll_history,
    manifest_sha256 bytea NOT NULL CHECK(octet_length(manifest_sha256)=32),
    contract_version text NOT NULL,
    approved_by text NOT NULL CHECK(approved_by<>''),
    PRIMARY KEY(request_id,interval_start,interval_end)
);
CREATE TABLE control.replay_result (
    request_id uuid NOT NULL, interval_start timestamptz NOT NULL,
    interval_end timestamptz NOT NULL, result_ref text NOT NULL,
    digest bytea NOT NULL CHECK(octet_length(digest)=32),
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(request_id,interval_start,interval_end),
    FOREIGN KEY(request_id,interval_start,interval_end) REFERENCES control.replay_input
);
