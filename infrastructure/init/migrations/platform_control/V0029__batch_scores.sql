CREATE TABLE ml_control.batch_manifest (
    batch_id uuid PRIMARY KEY,
    candidate_id uuid NOT NULL REFERENCES ml_control.candidate,
    generation bigint NOT NULL CHECK (generation>0),
    decision_at timestamptz NOT NULL,
    total integer NOT NULL CHECK (total>0),
    payload_hash bytea NOT NULL CHECK(octet_length(payload_hash)=32),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(candidate_id,decision_at)
);
ALTER TABLE ml_control.prediction ADD COLUMN batch_id uuid REFERENCES ml_control.batch_manifest;
CREATE UNIQUE INDEX prediction_source ON ml_control.prediction(batch_id,source_id);
CREATE TABLE ml_control.batch_commit (
    batch_id uuid PRIMARY KEY REFERENCES ml_control.batch_manifest,
    snapshot_id bigint NOT NULL, committed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE VIEW ops_reporting.batch_scores AS
 SELECT c.model_id,b.candidate_id,b.generation,b.decision_at,b.total,k.snapshot_id,k.committed_at
 FROM ml_control.batch_manifest b JOIN ml_control.candidate c USING(candidate_id)
 LEFT JOIN ml_control.batch_commit k USING(batch_id);
