CREATE VIEW ops_reporting.model_alert_state AS
 SELECT DISTINCT ON (e.model_id,e.process) e.model_id,e.process,e.as_of,e.candidate_id,
 e.result->>'state' AS state,e.recorded_at
 FROM ml_control.evaluation e JOIN ml_control.active a USING(model_id,candidate_id)
 ORDER BY e.model_id,e.process,e.as_of DESC;
