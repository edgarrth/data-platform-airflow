-- Flink emite la primera revisión. Las siguientes requieren autorización M07.
ALTER TABLE ml_control.prediction_delivery ADD CONSTRAINT prediction_delivery_initial_revision
    CHECK (revision=1);

ALTER TABLE ml_control.prediction_resolution ADD COLUMN recorded_by name NOT NULL DEFAULT session_user;
ALTER TABLE ml_control.prediction_resolution_commit ADD COLUMN committed_by name NOT NULL DEFAULT session_user;

CREATE FUNCTION ml_control.require_current_dispute(key uuid) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE approval ml_control.prediction_resolution_approval;
BEGIN
    SELECT * INTO STRICT approval FROM ml_control.prediction_resolution_approval WHERE approval_id=key;
    PERFORM pg_advisory_xact_lock(hashtextextended('ml-resolution:' || key::text,0));
    IF approval.approved_by=session_user OR NOT EXISTS (
        SELECT FROM ml_control.model_prediction_index i
        WHERE i.channel='REALTIME' AND i.prediction_id=approval.prediction_id
          AND i.revision=approval.previous_revision AND i.status='DISPUTED'
          AND NOT EXISTS (
              SELECT FROM ml_control.model_prediction_index later
              WHERE later.channel=i.channel AND later.prediction_id=i.prediction_id AND later.revision>i.revision
          )
    ) THEN
        RAISE EXCEPTION 'La resolución requiere una disputa vigente y un ejecutor independiente';
    END IF;
END $$;
REVOKE ALL ON FUNCTION ml_control.require_current_dispute(uuid) FROM PUBLIC;

CREATE FUNCTION ml_control.verify_prediction_resolution() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    NEW.recorded_by := session_user;
    PERFORM ml_control.require_current_dispute(NEW.approval_id);
    IF NOT EXISTS (
        SELECT FROM ml_control.prediction_resolution_approval a
        JOIN ml_control.prediction_delivery d ON d.receipt=a.source_receipt
        JOIN ml_control.prediction_observation o USING(receipt)
        JOIN ml_control.candidate c ON c.candidate_id=d.candidate_id
        JOIN ml_control.activation v ON v.candidate_id=c.candidate_id AND v.model_id=c.model_id
        JOIN ml_control.approval p ON p.approval_id=v.approval_id
        JOIN ml_control.validation t ON t.validation_id=p.validation_id AND t.candidate_id=c.candidate_id
        JOIN ml_control.governance g ON g.candidate_id=c.candidate_id
        WHERE a.approval_id=NEW.approval_id AND c.sha256=NEW.artifact_sha256
          AND g.sha256=c.sha256 AND o.feature_sha256=NEW.feature_sha256
          AND greatest(o.feature_event_time,o.feature_available_at)<=d.decision_at
          AND t.decision='APPROVED' AND p.actor::text<>c.trainer
          AND (c.manifest->>'threshold')::numeric BETWEEN 0 AND 1
          AND NEW.decision=CASE WHEN NEW.score>=(c.manifest->>'threshold')::numeric
                               THEN 'REVIEW' ELSE 'PASS' END
    ) THEN
        RAISE EXCEPTION 'La resolución no coincide con el artefacto, las features o el umbral aprobados';
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION ml_control.verify_prediction_resolution() FROM PUBLIC;
CREATE TRIGGER verify_prediction_resolution BEFORE INSERT ON ml_control.prediction_resolution
    FOR EACH ROW EXECUTE FUNCTION ml_control.verify_prediction_resolution();

CREATE FUNCTION ml_control.verify_prediction_resolution_commit() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    NEW.committed_by := session_user;
    PERFORM ml_control.require_current_dispute(NEW.approval_id);
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION ml_control.verify_prediction_resolution_commit() FROM PUBLIC;
CREATE TRIGGER verify_prediction_resolution_commit BEFORE INSERT ON ml_control.prediction_resolution_commit
    FOR EACH ROW EXECUTE FUNCTION ml_control.verify_prediction_resolution_commit();

CREATE TRIGGER protect_resolution_approval_truncate BEFORE TRUNCATE ON ml_control.prediction_resolution_approval
    FOR EACH STATEMENT EXECUTE FUNCTION control.guard_quality_history();
CREATE TRIGGER protect_resolution_truncate BEFORE TRUNCATE ON ml_control.prediction_resolution
    FOR EACH STATEMENT EXECUTE FUNCTION control.guard_quality_history();
CREATE TRIGGER protect_resolution_commit_truncate BEFORE TRUNCATE ON ml_control.prediction_resolution_commit
    FOR EACH STATEMENT EXECUTE FUNCTION control.guard_quality_history();

ALTER VIEW ml_control.model_prediction_index SET (security_barrier=true);
REVOKE ALL ON ml_control.prediction_resolution_approval,ml_control.prediction_resolution,
    ml_control.prediction_resolution_commit FROM PUBLIC;
