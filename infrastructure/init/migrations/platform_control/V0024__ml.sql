CREATE SCHEMA ml_control;
REVOKE ALL ON SCHEMA ml_control FROM PUBLIC;
CREATE TABLE ml_control.dataset(
 dataset_id uuid PRIMARY KEY,step text NOT NULL CHECK(step IN ('P06','P07','P09','P27','P16','P26','M01')),
 refs jsonb NOT NULL,manifest jsonb NOT NULL,checksum bytea NOT NULL CHECK(octet_length(checksum)=32),
 committed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE ml_control.candidate(
 candidate_id uuid PRIMARY KEY, model_id text NOT NULL, dataset_id uuid NOT NULL REFERENCES ml_control.dataset,
 trainer text NOT NULL,artifact_key text NOT NULL,sha256 bytea NOT NULL CHECK(octet_length(sha256)=32),
 manifest jsonb NOT NULL,trained_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(model_id,dataset_id,candidate_id)
);
CREATE TABLE ml_control.validation(
 validation_id uuid PRIMARY KEY,candidate_id uuid NOT NULL REFERENCES ml_control.candidate,
 decision text NOT NULL CHECK(decision IN ('APPROVED','REJECTED','NOT_EVALUABLE')),
 policy_version text NOT NULL,metrics jsonb NOT NULL,created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(candidate_id,policy_version)
);
CREATE TABLE ml_control.approval(
 approval_id uuid PRIMARY KEY,validation_id uuid NOT NULL REFERENCES ml_control.validation,
 actor name NOT NULL DEFAULT session_user,reason text NOT NULL CHECK(length(trim(reason))>=10),
 expected_generation bigint NOT NULL CHECK(expected_generation>=0),
 approved_at timestamptz NOT NULL DEFAULT clock_timestamp(),CHECK(actor=session_user)
);
CREATE TABLE ml_control.activation(
 model_id text NOT NULL,generation bigint NOT NULL CHECK(generation>0),candidate_id uuid NOT NULL REFERENCES ml_control.candidate,
 approval_id uuid NOT NULL UNIQUE REFERENCES ml_control.approval, previous_candidate_id uuid REFERENCES ml_control.candidate,
 activated_at timestamptz NOT NULL DEFAULT clock_timestamp(),PRIMARY KEY(model_id,generation)
);
CREATE VIEW ml_control.active AS SELECT DISTINCT ON(model_id) * FROM ml_control.activation ORDER BY model_id,generation DESC;
CREATE TABLE ml_control.evaluation(
 model_id text NOT NULL,process text NOT NULL,as_of timestamptz NOT NULL,candidate_id uuid NOT NULL REFERENCES ml_control.candidate,
 result jsonb NOT NULL,recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(model_id,process,as_of,candidate_id)
);
CREATE TABLE ml_control.governance(
 candidate_id uuid NOT NULL REFERENCES ml_control.candidate,entity_id uuid NOT NULL,sha256 bytea NOT NULL,
 verified_at timestamptz NOT NULL DEFAULT clock_timestamp(),PRIMARY KEY(candidate_id,entity_id)
);
CREATE VIEW ops_reporting.ml_status AS
 SELECT c.model_id,c.candidate_id,c.trained_at,v.validation_id,v.decision,v.metrics,a.generation,a.activated_at
 FROM ml_control.candidate c LEFT JOIN ml_control.validation v USING(candidate_id)
 LEFT JOIN ml_control.active a ON c.candidate_id=a.candidate_id;
CREATE VIEW ops_reporting.ml_evaluation AS SELECT * FROM ml_control.evaluation;
