CREATE TABLE control.flink_job (
    job_key text PRIMARY KEY CHECK(job_key IN ('fraud_risk_live','payment_correlation_live')),
    generation bigint NOT NULL DEFAULT 0 CHECK (generation>=0),
    job_id text CHECK(job_id ~ '^[0-9a-f]{32}$'),
    state text NOT NULL DEFAULT 'NEW' CHECK(state IN ('NEW','RUNNING','STOPPED')),
    model_release text NOT NULL DEFAULT 'PENDING_MODEL',
    checkpoint_path text,
    savepoint_path text,
    owner text, lease_until timestamptz,
    fence bigint NOT NULL DEFAULT 0,
    CHECK ((owner IS NULL)=(lease_until IS NULL))
);
INSERT INTO control.flink_job(job_key) VALUES ('fraud_risk_live'),('payment_correlation_live');
CREATE TABLE control.flink_approval (
    approval_id uuid PRIMARY KEY,
    job_key text NOT NULL REFERENCES control.flink_job,
    action text NOT NULL CHECK (action IN ('STOP_WITH_SAVEPOINT','RESTART','UPDATE_RELEASE','ROLLBACK','START')),
    expected_generation bigint NOT NULL,
    model_release text NOT NULL,
    approved_by text NOT NULL,
    valid_until timestamptz NOT NULL,
    UNIQUE(approval_id,job_key)
);
CREATE TABLE control.flink_operation (
    run_id text PRIMARY KEY, job_key text NOT NULL REFERENCES control.flink_job,
    generation bigint NOT NULL, action text NOT NULL, approval_id uuid UNIQUE,
    request_id text UNIQUE, savepoint_path text, job_id text, evidence jsonb,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(), finished_at timestamptz,
    FOREIGN KEY(approval_id,job_key) REFERENCES control.flink_approval(approval_id,job_key)
);
CREATE UNIQUE INDEX flink_inflight ON control.flink_operation(job_key) WHERE finished_at IS NULL;
CREATE VIEW ops_reporting.flink_runtime AS
 SELECT job_key, generation, state, model_release, lease_until, checkpoint_path IS NOT NULL AS checkpointed
 FROM control.flink_job;
CREATE INDEX transport_pending ON control.transport_outbox(created_at)
 WHERE dispatched_at IS NULL AND quarantined_at IS NULL;
ALTER TABLE control.cdc_validation ADD COLUMN emitted_at timestamptz;
