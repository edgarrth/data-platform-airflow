CREATE SCHEMA ops;
REVOKE ALL ON SCHEMA ops FROM PUBLIC;

CREATE TABLE ops.publication_ledger (
    publication_id uuid PRIMARY KEY,
    batch_id uuid,
    release_id text,
    checksum bytea NOT NULL CHECK (octet_length(checksum) = 32),
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (batch_id IS NOT NULL OR release_id IS NOT NULL)
);

CREATE TABLE ops.active_release (
    dataset text PRIMARY KEY,
    release_id text NOT NULL,
    publication_id uuid NOT NULL REFERENCES ops.publication_ledger
);
