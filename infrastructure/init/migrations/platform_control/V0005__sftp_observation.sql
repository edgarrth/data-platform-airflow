CREATE TABLE control.sftp_observation (
    source_id text NOT NULL,
    remote_path text NOT NULL,
    observation_generation bigint NOT NULL CHECK (observation_generation > 0),
    dataset_id text NOT NULL,
    route_policy text NOT NULL CHECK (route_policy IN ('hybrid','event','scheduled')),
    expected_window date NOT NULL,
    size_bytes bigint NOT NULL CHECK (size_bytes >= 0),
    remote_mtime bigint NOT NULL CHECK (remote_mtime >= 0),
    first_seen_at timestamptz NOT NULL,
    last_observed_at timestamptz NOT NULL,
    last_changed_at timestamptz NOT NULL,
    last_counted_at timestamptz NOT NULL,
    stable_observation_count integer NOT NULL CHECK (stable_observation_count > 0),
    observation_gap boolean NOT NULL DEFAULT false,
    awaiting_extra boolean NOT NULL DEFAULT false,
    status text NOT NULL CHECK (status IN ('OBSERVED','WRITING','STABLE_CANDIDATE','CLAIMED',
        'RAW_COMMITTED','DUPLICATE','REVISION_PENDING','SUPERSEDED','QUARANTINED')),
    claim_owner text,
    lease_until timestamptz,
    fence_version bigint NOT NULL DEFAULT 0,
    candidate_id uuid NOT NULL UNIQUE,
    attempt_id uuid,
    last_hash bytea CHECK (octet_length(last_hash)=32),
    deadline_at timestamptz NOT NULL,
    last_error_code text,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_rehashed_at timestamptz,
    last_verified_hash bytea CHECK (octet_length(last_verified_hash)=32),
    rehash_due_at timestamptz,
    rehash_scope_until timestamptz,
    current_generation boolean NOT NULL DEFAULT true,
    PRIMARY KEY (source_id, remote_path, observation_generation)
);
CREATE UNIQUE INDEX current_sftp_path ON control.sftp_observation(source_id, remote_path)
    WHERE current_generation;
CREATE INDEX sftp_rehash_due ON control.sftp_observation(rehash_due_at, remote_path)
    WHERE current_generation AND status IN ('RAW_COMMITTED','DUPLICATE');
CREATE INDEX sftp_ready ON control.sftp_observation(dataset_id,status,last_changed_at)
    WHERE current_generation;

CREATE TABLE control.sftp_signal (
    event_id uuid PRIMARY KEY,
    candidate_id uuid NOT NULL UNIQUE REFERENCES control.sftp_observation(candidate_id),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    emitted_at timestamptz,
    consumed_at timestamptz
);

CREATE TABLE control.sftp_capture (
    capture_id uuid PRIMARY KEY REFERENCES control.sftp_observation(candidate_id),
    file_id uuid NOT NULL UNIQUE REFERENCES control.file_registry,
    object_uri text NOT NULL UNIQUE,
    ciphertext_sha256 bytea NOT NULL CHECK (octet_length(ciphertext_sha256)=32),
    ciphertext_bytes bigint NOT NULL CHECK (ciphertext_bytes > 0),
    profile_version text NOT NULL,
    contract_version text NOT NULL,
    keyset_ref text NOT NULL CHECK (keyset_ref='settlements_raw'),
    keyset_version text NOT NULL,
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (keyset_ref,keyset_version) REFERENCES control.crypto_key_registry
);
