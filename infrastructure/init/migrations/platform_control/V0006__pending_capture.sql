CREATE TABLE control.sftp_pending (
    candidate_id uuid NOT NULL REFERENCES control.sftp_observation(candidate_id),
    attempt_id uuid NOT NULL,
    original_sha256 bytea NOT NULL CHECK (octet_length(original_sha256) = 32),
    manifest_uri text NOT NULL UNIQUE,
    manifest_sha256 bytea NOT NULL CHECK (octet_length(manifest_sha256) = 32),
    object_uri text NOT NULL UNIQUE,
    object_sha256 bytea NOT NULL CHECK (octet_length(object_sha256) = 32),
    object_bytes bigint NOT NULL CHECK (object_bytes > 0),
    keyset_version text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (candidate_id,attempt_id)
);
