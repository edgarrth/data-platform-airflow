-- §9.9.3. Los hallazgos nacen del historial de calidad, incluso si OM está desconectado.
-- Los grupos no tienen credenciales ni miembros automáticos.

CREATE TABLE control.incident_assignment (
    incident_id uuid PRIMARY KEY REFERENCES control.quality_result(evaluation_id),
    incident_assignee_ref text NOT NULL CHECK (incident_assignee_ref ~ '^[a-z][a-z0-9_]{1,62}$'),
    severity text NOT NULL CHECK (severity IN ('LOW','MEDIUM','HIGH','CRITICAL')),
    observed_business_impact text NOT NULL CHECK (length(trim(observed_business_impact)) BETWEEN 1 AND 500),
    target_resolution_at timestamptz NOT NULL,
    assigned_by name NOT NULL DEFAULT session_user,
    assigned_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (isfinite(target_resolution_at) AND target_resolution_at > assigned_at)
);

CREATE TABLE control.incident_resolution (
    incident_id uuid PRIMARY KEY REFERENCES control.incident_assignment,
    recovery_evaluation_id uuid NOT NULL REFERENCES control.quality_result(evaluation_id),
    root_cause text NOT NULL CHECK (length(trim(root_cause)) BETWEEN 1 AND 500),
    corrective_action_ref text NOT NULL CHECK (length(trim(corrective_action_ref)) BETWEEN 1 AND 250),
    resolved_by name NOT NULL DEFAULT session_user,
    resolved_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE FUNCTION control.check_incident() RETURNS trigger LANGUAGE plpgsql
SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    IF TG_TABLE_NAME='incident_assignment' THEN
        NEW.assigned_by := session_user;
        NEW.assigned_at := clock_timestamp();
        IF NOT EXISTS (SELECT FROM ops_reporting.quality_findings f WHERE f.evaluation_id=NEW.incident_id) THEN
            RAISE EXCEPTION 'Se requiere un hallazgo de calidad';
        END IF;
    ELSE
        NEW.resolved_by := session_user;
        NEW.resolved_at := clock_timestamp();
        IF NOT EXISTS (
            SELECT FROM control.incident_assignment a
            JOIN ops_reporting.quality_findings f ON f.evaluation_id=a.incident_id
            JOIN control.quality_evaluation_plan original ON original.plan_id=f.plan_id
            JOIN control.quality_result r ON r.evaluation_id=NEW.recovery_evaluation_id
            JOIN control.quality_evaluation_plan p ON p.plan_id=r.plan_id
            WHERE a.incident_id=NEW.incident_id AND a.assigned_by<>session_user
                AND a.incident_assignee_ref<>session_user::text
                AND p.previous_plan_id=original.plan_id AND p.case_id=original.case_id
                AND p.layer=original.layer AND p.business_date=original.business_date
                AND p.status='APPROVED' AND r.status='PASS' AND r.finished_at>f.finished_at
                AND r.rule_id=f.rule_id AND r.rule_version=f.rule_version
                AND r.dimension=f.dimension AND r.check_phase=f.check_phase
        ) THEN
            RAISE EXCEPTION 'Se requiere un cierre independiente con revalidación aprobada';
        END IF;
    END IF;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION control.check_incident() FROM PUBLIC;
CREATE TRIGGER assign_finding BEFORE INSERT ON control.incident_assignment
    FOR EACH ROW EXECUTE FUNCTION control.check_incident();
CREATE TRIGGER close_finding BEFORE INSERT ON control.incident_resolution
    FOR EACH ROW EXECUTE FUNCTION control.check_incident();
CREATE TRIGGER preserve_assignment BEFORE UPDATE OR DELETE ON control.incident_assignment
    FOR EACH ROW EXECUTE FUNCTION control.guard_quality_history();
CREATE TRIGGER preserve_resolution BEFORE UPDATE OR DELETE ON control.incident_resolution
    FOR EACH ROW EXECUTE FUNCTION control.guard_quality_history();

CREATE VIEW ops_reporting.quality_traceability AS
SELECT q.evaluation_id,
       'settlement.'||q.dimension AS risk_id,
       q.rule_id||'.'||q.check_phase AS control_id,
       'DETECTIVE'::text AS control_type,
       'edep_lake.edep.silver.settlements'::text AS asset_ref,
       p.batch_id AS source_batch_id,p.plan_id,p.candidate_id,
       'edep_'||q.rule_id||'_'||q.check_phase||'_v'||q.rule_version AS transformation_rule_ref,
       'FinancialReconciliation'::text AS destination_consumer_ref,
       'finance_data'::text AS data_responsible_ref,'data_governance'::text AS control_responsible_ref,
       q.run_id,q.task_id,q.status AS validation_status,q.finished_at AS traceability_validated_at,
       q.dimension AS quality_dimension,q.numerator,q.denominator,
       CASE WHEN q.status<>'PASS' THEN q.evaluation_id END AS incident_id,
       CASE WHEN q.status<>'PASS' THEN q.finished_at END AS detected_at,
       q.cause AS issue_description,
       CASE WHEN q.status='PASS' THEN NULL WHEN r.incident_id IS NOT NULL THEN 'RESOLVED'
           WHEN a.incident_id IS NOT NULL THEN 'ASSIGNED' ELSE 'OPEN' END AS incident_status,
       a.incident_assignee_ref,a.severity,a.assigned_by,a.assigned_at,
       a.observed_business_impact,a.target_resolution_at,r.resolved_by,r.resolved_at,
       r.root_cause,r.corrective_action_ref,r.recovery_evaluation_id
FROM control.quality_result q JOIN control.quality_evaluation_plan p USING(plan_id)
LEFT JOIN control.incident_assignment a ON a.incident_id=q.evaluation_id
LEFT JOIN control.incident_resolution r ON r.incident_id=q.evaluation_id
WHERE p.case_id='CRY-SFTP-01';

GRANT CONNECT ON DATABASE platform_control TO quality_steward,quality_owner;
GRANT USAGE ON SCHEMA control,ops_reporting TO quality_steward,quality_owner;
GRANT SELECT ON ops_reporting.quality_traceability TO quality_steward,quality_owner;
GRANT INSERT (incident_id,incident_assignee_ref,severity,observed_business_impact,target_resolution_at)
    ON control.incident_assignment TO quality_steward;
GRANT INSERT (incident_id,recovery_evaluation_id,root_cause,corrective_action_ref)
    ON control.incident_resolution TO quality_owner;
