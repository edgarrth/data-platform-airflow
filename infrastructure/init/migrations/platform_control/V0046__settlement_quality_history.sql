CREATE VIEW ops_reporting.quality_rule_evaluation_detail AS
SELECT p.case_id,p.plan_id,p.previous_plan_id,p.batch_id,p.candidate_id,p.layer,p.variant,
       p.business_date,p.status AS gate,p.created_at,q.evaluation_id,
       rule->>'dimension' AS dimension, rule->>'id' AS rule_id,
       rule->>'version' AS rule_version, rule->>'phase' AS check_phase,
       coalesce((rule->>'critical')::boolean,true) AS critical,
       coalesce(q.status, CASE WHEN p.status='OPEN' THEN 'NOT_RUN' ELSE 'NOT_EVALUATED' END) AS status,
       coalesce(q.cause, CASE WHEN q.evaluation_id IS NULL AND p.status<>'OPEN'
                            THEN 'MISSING_RESULT' END) AS cause,
       q.total,q.evaluated,q.excluded,q.numerator,q.denominator,
       coalesce(q.threshold,(rule->>'max')::numeric) AS threshold,
       q.executor,q.dag_id,q.run_id,q.task_id,q.started_at,q.finished_at
FROM control.quality_evaluation_plan p
CROSS JOIN LATERAL jsonb_array_elements(p.expected_rules) rule
LEFT JOIN control.quality_result q
  ON q.plan_id=p.plan_id AND q.rule_id=rule->>'id'
 AND q.rule_version=rule->>'version' AND q.check_phase=rule->>'phase'
 AND q.dimension=rule->>'dimension'
WHERE p.case_id='CRY-SFTP-01';

CREATE VIEW ops_reporting.quality_dimension_history AS
SELECT case_id,plan_id,previous_plan_id,batch_id,candidate_id,layer,variant,business_date,
       gate,created_at,dimension,
       count(*) AS expected_rules,count(evaluation_id) AS terminal_results,
       count(*) FILTER (WHERE status IN ('PASS','FAIL')) AS measured_results,
       count(*) FILTER (WHERE status='PASS') AS passed,
       count(*) FILTER (WHERE status='FAIL') AS failed,
       count(*) FILTER (WHERE status='ERROR') AS errors,
       count(*) FILTER (WHERE status='NOT_EVALUATED') AS not_evaluated,
       count(*) FILTER (WHERE status='NOT_RUN') AS not_run,
       CASE
           WHEN bool_or(status='FAIL' AND critical) THEN 'FAIL'
           WHEN bool_or(status='ERROR') THEN 'ERROR'
           WHEN bool_or(status='NOT_EVALUATED') THEN 'NOT_EVALUATED'
           WHEN bool_or(status='NOT_RUN') THEN 'NOT_RUN'
           WHEN bool_or(status='FAIL') THEN 'FAIL'
           WHEN bool_and(status='PASS') THEN 'PASS'
       END AS status,
       max(finished_at) AS finished_at
FROM ops_reporting.quality_rule_evaluation_detail
GROUP BY case_id,plan_id,previous_plan_id,batch_id,candidate_id,layer,
         variant,business_date,gate,created_at,dimension;

CREATE VIEW ops_reporting.quality_demo_phase_matrix AS
SELECT h.*,
       CASE
           WHEN h.variant='baseline' THEN 'baseline'
           WHEN p.plan_id IS NOT NULL AND p.status='BLOCKED' AND h.gate='APPROVED'
             AND t.status='FAIL' THEN 'recovery'
           ELSE 'adverse'
       END AS phase
FROM ops_reporting.quality_dimension_history h
LEFT JOIN control.quality_evaluation_plan p
  ON p.plan_id=h.previous_plan_id AND p.case_id=h.case_id AND p.layer=h.layer
 AND p.business_date=h.business_date
LEFT JOIN ops_reporting.quality_dimension_history t
  ON t.plan_id=p.plan_id AND t.dimension=h.dimension;
