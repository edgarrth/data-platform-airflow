ALTER TABLE control.alert_event
    ALTER COLUMN run_id DROP NOT NULL,
    ADD COLUMN expected_at timestamptz,
    ADD COLUMN expectation_key text,
    ADD CONSTRAINT alert_event_subject CHECK (
        (run_id IS NOT NULL AND expected_at IS NULL AND expectation_key IS NULL
            AND reason NOT IN ('EXPECTED_RUN_MISSING','INPUT_OVERDUE'))
        OR
        (run_id IS NULL AND expected_at IS NOT NULL AND expectation_key IS NOT NULL
            AND reason IN ('EXPECTED_RUN_MISSING','INPUT_OVERDUE') AND task_id='')
    );

CREATE INDEX alert_open_expectation ON control.alert_event(dag_id, reason)
    WHERE run_id IS NULL AND resolved_at IS NULL;

CREATE OR REPLACE VIEW ops_reporting.alerts AS
SELECT a.event_id, coalesce(m.mesh,o.payload->>'mesh_id') AS mesh,
       a.dag_id,a.run_id,a.reason,a.created_at,a.resolved_at,a.acknowledged_at,
       coalesce(m.url,o.payload->>'airflow_url') AS url,a.expected_at,a.expectation_key
FROM control.alert_event a LEFT JOIN control.mesh_run m USING(dag_id,run_id)
LEFT JOIN control.alert_outbox o ON o.alert_id=a.event_id;

CREATE OR REPLACE VIEW ops_reporting.alert_delivery_summary AS
SELECT e.event_id,o.state,o.attempts,o.redrive_version,o.next_retry_at,o.delivered_at,o.last_error,
       d.received_at,e.dag_id,e.run_id,e.reason,o.payload->>'severity' AS severity,
       o.payload->>'policy_version' AS policy_version,o.payload->>'policy_sha256' AS policy_sha256,
       o.payload->'airflow_audit'->>'event' AS airflow_audit_event,
       o.payload->'airflow_audit'->>'event_log_id' AS airflow_audit_id,
       nullif(e.task_id,'') AS task_id,
       CASE WHEN e.task_id<>'' THEN e.map_index END AS map_index,
       CASE WHEN e.task_id<>'' THEN e.try_number END AS try_number,
       o.payload->>'source' AS source,e.expected_at,e.expectation_key
FROM control.alert_event e JOIN control.alert_outbox o ON o.alert_id=e.event_id
LEFT JOIN control.alert_delivery d USING(alert_id);
