CREATE TABLE ml_control.prediction(
 prediction_id text NOT NULL CHECK(prediction_id ~ '^[0-9a-f]{64}$'),
 revision bigint NOT NULL CHECK(revision>0),model_id text NOT NULL,
 candidate_id uuid NOT NULL REFERENCES ml_control.candidate,
 source_id text NOT NULL,t0 date NOT NULL,score double precision NOT NULL CHECK(score BETWEEN 0 AND 1),
 decision text NOT NULL CHECK(decision IN ('REVIEW','PASS')),
 feature_snapshot_id uuid NOT NULL REFERENCES ml_control.dataset,
 predicted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(prediction_id,revision)
);
