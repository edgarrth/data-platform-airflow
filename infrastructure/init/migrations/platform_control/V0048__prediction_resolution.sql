CREATE TABLE ml_control.prediction_resolution_approval (
    approval_id uuid PRIMARY KEY,
    prediction_id text NOT NULL CHECK (prediction_id ~ '^[0-9a-f]{64}$'),
    previous_revision bigint NOT NULL CHECK (previous_revision>0),
    source_receipt bigint NOT NULL REFERENCES ml_control.prediction_delivery(receipt),
    reason text NOT NULL CHECK (length(trim(reason)) BETWEEN 10 AND 500),
    approved_by name NOT NULL DEFAULT session_user,
    approved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (prediction_id,previous_revision)
);

CREATE TABLE ml_control.prediction_resolution (
    approval_id uuid PRIMARY KEY REFERENCES ml_control.prediction_resolution_approval,
    score numeric NOT NULL CHECK (score BETWEEN 0 AND 1),
    decision text NOT NULL CHECK (decision IN ('PASS','REVIEW')),
    artifact_sha256 bytea NOT NULL CHECK (octet_length(artifact_sha256)=32),
    feature_sha256 bytea NOT NULL CHECK (octet_length(feature_sha256)=32),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE ml_control.prediction_resolution_commit (
    approval_id uuid PRIMARY KEY REFERENCES ml_control.prediction_resolution,
    silver_snapshot_id bigint NOT NULL CHECK (silver_snapshot_id>0),
    gold_snapshot_id bigint NOT NULL CHECK (gold_snapshot_id>0),
    payload_sha256 bytea NOT NULL CHECK (octet_length(payload_sha256)=32),
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TRIGGER freeze_prediction_resolution_approval
    BEFORE UPDATE OR DELETE ON ml_control.prediction_resolution_approval
    FOR EACH ROW EXECUTE FUNCTION control.guard_quality_history();
CREATE TRIGGER freeze_prediction_resolution
    BEFORE UPDATE OR DELETE ON ml_control.prediction_resolution
    FOR EACH ROW EXECUTE FUNCTION control.guard_quality_history();
CREATE TRIGGER freeze_prediction_resolution_commit
    BEFORE UPDATE OR DELETE ON ml_control.prediction_resolution_commit
    FOR EACH ROW EXECUTE FUNCTION control.guard_quality_history();

ALTER VIEW ml_control.model_prediction_index RENAME TO prediction_delivery_index;
CREATE VIEW ml_control.model_prediction_index AS
SELECT * FROM ml_control.prediction_delivery_index
UNION ALL
SELECT 'REALTIME',a.prediction_id,a.previous_revision+1,d.candidate_id,d.decision_at,
       r.decision,r.score,r.score,r.score,1::bigint,a.source_receipt,c.gold_snapshot_id
FROM ml_control.prediction_resolution_commit c
JOIN ml_control.prediction_resolution r USING(approval_id)
JOIN ml_control.prediction_resolution_approval a USING(approval_id)
JOIN ml_control.prediction_delivery d ON d.receipt=a.source_receipt;

CREATE OR REPLACE VIEW ops_reporting.prediction_coverage AS
SELECT channel,status,count(*) identities,sum(deliveries-1) replays,
       count(*) FILTER(WHERE high>low) prediction_divergence,
       count(*) FILTER(WHERE snapshot_id IS NOT NULL AND status IN ('PASS','REVIEW')) eligible
FROM (
    SELECT DISTINCT ON (channel,prediction_id) *
    FROM ml_control.model_prediction_index ORDER BY channel,prediction_id,revision DESC
) selected
GROUP BY channel,status;

CREATE FUNCTION ml_control.check_prediction_resolution_approval() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    NEW.approved_by := session_user;
    IF NOT EXISTS (
        SELECT 1 FROM ml_control.model_prediction_index i
        JOIN ml_control.prediction_delivery d USING(prediction_id,revision,candidate_id)
        JOIN ml_control.prediction_observation o USING(receipt)
        JOIN ml_control.candidate c ON c.candidate_id=d.candidate_id
        WHERE i.channel='REALTIME' AND i.status='DISPUTED'
          AND i.prediction_id=NEW.prediction_id AND i.revision=NEW.previous_revision
          AND d.receipt=NEW.source_receipt AND d.score IS NOT NULL AND o.feature_sha256 IS NOT NULL
          AND o.feature_available_at<=d.decision_at AND o.feature_event_time<=d.decision_at
          AND c.trainer<>session_user::text
          AND NOT EXISTS (
              SELECT 1 FROM ml_control.model_prediction_index later
              WHERE later.channel=i.channel AND later.prediction_id=i.prediction_id AND later.revision>i.revision
          )
    ) THEN
        RAISE EXCEPTION 'Se requiere una disputa vigente y una observación histórica exacta';
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION ml_control.check_prediction_resolution_approval() FROM PUBLIC;
CREATE TRIGGER check_prediction_resolution_approval
    BEFORE INSERT ON ml_control.prediction_resolution_approval FOR EACH ROW
    EXECUTE FUNCTION ml_control.check_prediction_resolution_approval();
