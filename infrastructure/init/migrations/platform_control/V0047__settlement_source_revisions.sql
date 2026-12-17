CREATE TABLE control.settlement_source_revision (
    capture_id uuid PRIMARY KEY REFERENCES control.sftp_capture,
    previous_quality_plan_id uuid NOT NULL REFERENCES control.quality_evaluation_plan,
    variant text NOT NULL CHECK (variant ~ '^[a-z][a-z0-9_]{0,62}$' AND variant<>'baseline'),
    approved_by name NOT NULL DEFAULT session_user,
    approved_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE FUNCTION control.check_settlement_source_revision() RETURNS trigger LANGUAGE plpgsql
SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    NEW.approved_by := session_user;
    NEW.approved_at := clock_timestamp();
    IF NOT EXISTS (
        SELECT 1
        FROM control.quality_evaluation_plan p
        JOIN control.sftp_observation origin ON origin.candidate_id=p.batch_id
        JOIN control.sftp_observation revision ON revision.candidate_id=NEW.capture_id
        JOIN control.sftp_capture capture ON capture.capture_id=revision.candidate_id
        JOIN control.data_publication b ON b.batch_id=capture.capture_id
        WHERE p.plan_id=NEW.previous_quality_plan_id AND p.case_id='CRY-SFTP-01'
          AND p.status IN ('APPROVED','BLOCKED') AND p.layer='SILVER'
          AND origin.dataset_id='settlements' AND revision.dataset_id='settlements'
          AND origin.source_id=revision.source_id AND origin.remote_path=revision.remote_path
          AND p.business_date=revision.expected_window
          AND origin.observation_generation<revision.observation_generation
          AND b.dataset='settlements' AND b.target_type='BRONZE' AND b.status='COMMITTED'
    ) THEN
        RAISE EXCEPTION 'Se requiere una revisión comprometida de la misma ruta y ventana';
    END IF;
    RETURN NEW;
END $$;

REVOKE ALL ON FUNCTION control.check_settlement_source_revision() FROM PUBLIC;
CREATE TRIGGER check_settlement_source_revision BEFORE INSERT ON control.settlement_source_revision
    FOR EACH ROW EXECUTE FUNCTION control.check_settlement_source_revision();
CREATE TRIGGER preserve_settlement_source_revision BEFORE UPDATE OR DELETE ON control.settlement_source_revision
    FOR EACH ROW EXECUTE FUNCTION control.guard_quality_history();

GRANT SELECT ON control.settlement_source_revision TO ingest,quality_owner;
GRANT INSERT (capture_id,previous_quality_plan_id,variant)
    ON control.settlement_source_revision TO quality_owner;
