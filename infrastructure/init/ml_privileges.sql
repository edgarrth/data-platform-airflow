GRANT CONNECT ON DATABASE platform_control TO ml_validator;
GRANT USAGE ON SCHEMA ml_control TO ingest,ml_validator;
GRANT SELECT ON ALL TABLES IN SCHEMA ml_control TO ingest;
GRANT INSERT ON ml_control.batch_manifest,ml_control.batch_commit,ml_control.prediction_delivery,
    ml_control.prediction_rejection,ml_control.prediction_observation,ml_control.evaluation_input TO ingest;
GRANT SELECT ON ml_control.validation,ml_control.candidate,ml_control.active TO ml_validator;
GRANT INSERT(approval_id,validation_id,reason,expected_generation) ON ml_control.approval TO ml_validator;
GRANT EXECUTE ON FUNCTION ml_control.approve_label_release(uuid,uuid,uuid,timestamptz,text) TO ml_validator;
GRANT INSERT ON ml_control.dataset,ml_control.candidate,ml_control.validation,
    ml_control.activation,ml_control.evaluation,ml_control.governance,ml_control.prediction TO ingest;
GRANT INSERT (approval_id,prediction_id,previous_revision,source_receipt,reason)
    ON ml_control.prediction_resolution_approval TO ml_validator;
GRANT EXECUTE ON FUNCTION ml_control.require_current_dispute(uuid) TO ingest;
GRANT INSERT (approval_id,score,decision,artifact_sha256,feature_sha256)
    ON ml_control.prediction_resolution TO ingest;
GRANT INSERT (approval_id,silver_snapshot_id,gold_snapshot_id,payload_sha256)
    ON ml_control.prediction_resolution_commit TO ingest;
GRANT INSERT ON ml_control.risk_aggregate_plan,ml_control.risk_aggregate_commit TO ingest;
GRANT USAGE ON SCHEMA ops_reporting TO ml_validator;
GRANT SELECT ON ops_reporting.prediction_disputes TO ml_validator;
