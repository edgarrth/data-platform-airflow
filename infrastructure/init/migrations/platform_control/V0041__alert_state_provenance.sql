CREATE OR REPLACE VIEW ops_reporting.alert_delivery_summary AS
SELECT e.event_id,o.state,o.attempts,o.redrive_version,o.next_retry_at,o.delivered_at,o.last_error,
       d.received_at,e.dag_id,e.run_id,e.reason,o.payload->>'severity' AS severity,
       o.payload->>'policy_version' AS policy_version,o.payload->>'policy_sha256' AS policy_sha256,
       o.payload->'airflow_audit'->>'event' AS airflow_audit_event,
       o.payload->'airflow_audit'->>'event_log_id' AS airflow_audit_id
FROM control.alert_event e JOIN control.alert_outbox o ON o.alert_id=e.event_id
LEFT JOIN control.alert_delivery d USING(alert_id);
