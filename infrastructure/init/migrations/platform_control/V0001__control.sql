CREATE SCHEMA control;
REVOKE ALL ON SCHEMA control FROM PUBLIC;

CREATE TABLE control.pipeline_execution (
    execution_id uuid PRIMARY KEY,
    dag_id text NOT NULL,
    run_id text NOT NULL,
    data_interval_start timestamptz,
    data_interval_end timestamptz,
    code_version text NOT NULL,
    status text NOT NULL,
    started_at timestamptz NOT NULL,
    finished_at timestamptz,
    error_code text,
    UNIQUE (dag_id, run_id),
    CHECK (data_interval_end >= data_interval_start),
    CHECK (finished_at >= started_at)
);

CREATE TABLE control.data_batch (
    batch_id uuid PRIMARY KEY,
    dataset text NOT NULL,
    contract_version text NOT NULL,
    input_identity text NOT NULL,
    processing_version text NOT NULL,
    state text NOT NULL,
    attempt_id uuid NOT NULL,
    manifest_uri text,
    lease_until timestamptz,
    fencing_token bigint NOT NULL CHECK (fencing_token > 0),
    input_count bigint CHECK (input_count >= 0),
    output_count bigint CHECK (output_count >= 0),
    rejected_count bigint CHECK (rejected_count >= 0),
    UNIQUE (dataset, input_identity, processing_version)
);

CREATE TABLE control.pipeline_checkpoint (
    pipeline_id text NOT NULL,
    source_id text NOT NULL,
    partition_key text NOT NULL,
    cursor_value jsonb NOT NULL,
    version bigint NOT NULL CHECK (version >= 0),
    last_batch_id uuid REFERENCES control.data_batch,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (pipeline_id, source_id, partition_key)
);

CREATE TABLE control.file_registry (
    file_id uuid PRIMARY KEY,
    source_id text NOT NULL,
    remote_path text NOT NULL,
    sha256 bytea NOT NULL CHECK (octet_length(sha256) = 32),
    bytes bigint NOT NULL CHECK (bytes >= 0),
    batch_id uuid NOT NULL REFERENCES control.data_batch,
    status text NOT NULL,
    archive_uri text,
    UNIQUE (source_id, remote_path, sha256)
);
