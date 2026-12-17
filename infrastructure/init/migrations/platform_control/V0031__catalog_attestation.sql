CREATE TABLE control.catalog_attestation (
    release_id uuid NOT NULL REFERENCES control.gold_candidate,
    snapshot_hash bytea NOT NULL CHECK(octet_length(snapshot_hash)=32),
    proof_hash bytea NOT NULL CHECK(octet_length(proof_hash)=32),
    proof jsonb NOT NULL CHECK(jsonb_typeof(proof->'physical')='object'
        AND jsonb_typeof(proof->'logical')='array' AND jsonb_typeof(proof->'business')='object'
        AND proof ?& ARRAY['physical','logical','business']),
    verified_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(release_id, snapshot_hash,proof_hash)
);
CREATE VIEW ops_reporting.catalog_lineage AS
    SELECT release_id,verified_at,encode(proof_hash,'hex') AS digest,
        jsonb_array_length(proof->'logical') AS edges,
        (SELECT count(*) FROM jsonb_object_keys(proof->'physical')) AS assets
    FROM control.catalog_attestation;
