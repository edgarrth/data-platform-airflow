CREATE TABLE ml_control.risk_aggregate_plan (
    publication_id uuid PRIMARY KEY,
    as_of timestamptz NOT NULL,
    evaluations jsonb NOT NULL CHECK (jsonb_array_length(evaluations)>0),
    payload_sha256 bytea NOT NULL CHECK (octet_length(payload_sha256)=32)
);
CREATE TABLE ml_control.risk_aggregate_commit (
    publication_id uuid PRIMARY KEY REFERENCES ml_control.risk_aggregate_plan,
    snapshot_id bigint NOT NULL CHECK (snapshot_id>0),
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER freeze_risk_aggregate_plan BEFORE UPDATE OR DELETE ON ml_control.risk_aggregate_plan
    FOR EACH ROW EXECUTE FUNCTION control.guard_quality_history();
CREATE TRIGGER freeze_risk_aggregate_commit BEFORE UPDATE OR DELETE ON ml_control.risk_aggregate_commit
    FOR EACH ROW EXECUTE FUNCTION control.guard_quality_history();
