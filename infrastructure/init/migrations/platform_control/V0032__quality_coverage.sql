-- Un plan por lote y corte. La medición sigue siendo inmutable tras una reevaluación.
CREATE TABLE control.silver_quality_plan(
    silver_plan_id uuid NOT NULL REFERENCES control.silver_plan,
    batch_id uuid NOT NULL REFERENCES control.data_batch,
    quality_plan_id uuid NOT NULL UNIQUE REFERENCES control.quality_evaluation_plan,
    PRIMARY KEY(silver_plan_id,batch_id)
);

CREATE VIEW ops_reporting.quality_coverage AS
WITH dimensions(dimension) AS (
    VALUES ('accuracy'),('completeness'),('consistency'),('validity'),('timeliness'),('uniqueness')
), expanded AS (
    SELECT p.plan_id,p.batch_id,p.candidate_id,p.variant,p.created_at,p.status gate,d.dimension,
        r->>'id' rule_id,r->>'phase' phase,r->>'version' version,
        coalesce((r->>'critical')::boolean,true) critical
    FROM control.quality_evaluation_plan p CROSS JOIN dimensions d
    LEFT JOIN LATERAL jsonb_array_elements(p.expected_rules) r ON r->>'dimension'=d.dimension
    WHERE p.case_id='CRY-SFTP-01'
)
SELECT e.plan_id,e.candidate_id,e.batch_id,e.variant,e.created_at,e.gate,e.dimension,
    count(e.rule_id) expected,count(q.evaluation_id) observed,
    count(*) FILTER (WHERE q.status='PASS') passed,
    count(*) FILTER (WHERE q.status='FAIL') failed,
    count(*) FILTER (WHERE q.status='ERROR') errors,
    count(*) FILTER (WHERE q.status='NOT_EVALUATED') not_evaluated,
    count(*) FILTER (WHERE q.status='FAIL' AND e.critical) critical_failures,
    coalesce(bool_and(q.evaluation_id IS NOT NULL AND q.status IN ('PASS','FAIL')
        AND q.evaluated>0 AND q.evaluated=q.total),false) complete
FROM expanded e LEFT JOIN control.quality_result q ON
    q.plan_id=e.plan_id AND q.dimension=e.dimension AND q.rule_id=e.rule_id
    AND q.rule_version=e.version AND q.check_phase=e.phase
GROUP BY e.plan_id,e.candidate_id,e.batch_id,e.variant,e.created_at,e.gate,e.dimension;

CREATE VIEW ops_reporting.quality_findings AS
SELECT p.plan_id,p.candidate_id,p.batch_id,q.evaluation_id,q.dimension,q.rule_id,q.rule_version,
    q.check_phase,q.status,q.cause,q.evaluated,q.total,q.numerator,q.threshold,q.finished_at,
    recovery.evaluation_id AS recovery_evaluation_id,recovery.finished_at AS recovered_at
FROM control.quality_result q JOIN control.quality_evaluation_plan p USING(plan_id)
LEFT JOIN LATERAL (
    SELECT n.evaluation_id,n.finished_at
    FROM control.quality_evaluation_plan next_plan JOIN control.quality_result n USING(plan_id)
    WHERE next_plan.previous_plan_id=p.plan_id AND next_plan.status='APPROVED'
    AND n.rule_id=q.rule_id AND n.rule_version=q.rule_version AND n.check_phase=q.check_phase
    AND n.dimension=q.dimension AND n.status='PASS' AND n.finished_at>q.finished_at
    ORDER BY n.finished_at LIMIT 1
) recovery ON true WHERE q.status<>'PASS';
