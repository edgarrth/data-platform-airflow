CREATE TABLE control.airflow_callback (
    dag_id text NOT NULL CHECK (dag_id ~ '^[A-Za-z0-9_.-]{1,250}$'),
    run_id text NOT NULL CHECK (length(run_id) BETWEEN 1 AND 250 AND run_id !~ '[[:cntrl:]]'),
    task_id text NOT NULL CHECK (task_id ~ '^[A-Za-z0-9_.-]{0,250}$'),
    map_index integer NOT NULL CHECK (map_index >= -1),
    try_number integer NOT NULL CHECK (try_number >= 0),
    event_type text NOT NULL,
    lifecycle_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00',
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    next_check_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    check_attempts integer NOT NULL DEFAULT 0 CHECK (check_attempts>=0),
    reconciled_at timestamptz,
    reconciliation_run text,
    reconciliation_result text CHECK (
        reconciliation_result IN ('VERIFIED','MISMATCH','UNREGISTERED','UNOBSERVABLE')
    ),
    CHECK ((reconciled_at IS NULL AND reconciliation_run IS NULL AND reconciliation_result IS NULL)
        OR (reconciled_at IS NOT NULL AND reconciliation_run IS NOT NULL AND reconciliation_result IS NOT NULL)),
    PRIMARY KEY (dag_id,run_id,task_id,map_index,try_number,event_type,lifecycle_at),
    CHECK (
        (task_id='' AND map_index=-1 AND try_number=0 AND event_type IN ('DAG_FAILED','DAG_SUCCEEDED'))
        OR (task_id<>'' AND try_number>0 AND event_type IN ('TASK_FAILED','TASK_RETRY','TASK_SUCCEEDED'))
    )
);

CREATE INDEX airflow_callback_pending ON control.airflow_callback(next_check_at,occurred_at)
    WHERE reconciled_at IS NULL;
CREATE INDEX airflow_callback_run_pending ON control.airflow_callback(dag_id,run_id,next_check_at)
    WHERE reconciled_at IS NULL;
GRANT SELECT,UPDATE(next_check_at,check_attempts,reconciled_at,reconciliation_run,reconciliation_result)
    ON control.airflow_callback TO ingest;

ALTER TABLE control.alert_event
    ADD COLUMN task_id text NOT NULL DEFAULT '' CHECK (task_id ~ '^[A-Za-z0-9_.-]{0,250}$'),
    ADD COLUMN map_index integer NOT NULL DEFAULT -1 CHECK (map_index>=-1),
    ADD COLUMN try_number integer NOT NULL DEFAULT 0 CHECK (try_number>=0),
    ADD COLUMN lifecycle_at timestamptz NOT NULL DEFAULT '1970-01-01 00:00:00+00',
    ADD CHECK ((task_id='' AND map_index=-1 AND try_number=0)
        OR (task_id<>'' AND reason IN ('TASK_FAILED','TASK_RETRY'))),
    DROP CONSTRAINT alert_event_dag_id_run_id_reason_key,
    ADD UNIQUE (dag_id,run_id,reason,task_id,map_index,try_number,lifecycle_at);

UPDATE control.alert_event e SET lifecycle_at=coalesce(r.started_at,'1970-01-01 00:00:00+00')
FROM control.mesh_run r WHERE (e.dag_id,e.run_id)=(r.dag_id,r.run_id);
CREATE INDEX alert_task_open ON control.alert_event(dag_id,run_id,task_id,map_index)
    WHERE task_id<>'' AND resolved_at IS NULL;

CREATE FUNCTION control.record_airflow_callback(
    dag text, run text, task text, mapped integer, attempt integer, event text,
    lifecycle timestamptz DEFAULT '1970-01-01 00:00:00+00'
) RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog AS $$
    INSERT INTO control.airflow_callback(dag_id,run_id,task_id,map_index,try_number,event_type,lifecycle_at)
    SELECT dag,run,task,mapped,attempt,event,coalesce(lifecycle,'1970-01-01 00:00:00+00')
    WHERE event NOT IN ('DAG_SUCCEEDED','TASK_SUCCEEDED') OR EXISTS (
        SELECT FROM control.airflow_callback c
        WHERE (c.dag_id,c.run_id,c.task_id,c.map_index)=(dag,run,task,mapped)
          AND c.event_type IN ('DAG_FAILED','TASK_FAILED','TASK_RETRY')
    ) OR (event='TASK_SUCCEEDED' AND EXISTS (
        SELECT FROM control.alert_event e
        WHERE (e.dag_id,e.run_id,e.task_id,e.map_index)=(dag,run,task,mapped)
          AND e.try_number<attempt AND e.resolved_at IS NULL
    ))
    ON CONFLICT DO NOTHING;
$$;
REVOKE ALL ON FUNCTION control.record_airflow_callback(text,text,text,integer,integer,text,timestamptz) FROM PUBLIC;

CREATE FUNCTION control.protect_reconciled_callback() RETURNS trigger LANGUAGE plpgsql
SET search_path=pg_catalog AS $$
BEGIN
    IF OLD.reconciled_at IS NOT NULL THEN
        RAISE EXCEPTION 'La reconciliación registrada es inmutable';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER protect_reconciled_callback BEFORE UPDATE ON control.airflow_callback
FOR EACH ROW EXECUTE FUNCTION control.protect_reconciled_callback();

CREATE OR REPLACE VIEW ops_reporting.alert_delivery_summary AS
SELECT e.event_id,o.state,o.attempts,o.redrive_version,o.next_retry_at,o.delivered_at,o.last_error,
       d.received_at,e.dag_id,e.run_id,e.reason,o.payload->>'severity' AS severity,
       o.payload->>'policy_version' AS policy_version,o.payload->>'policy_sha256' AS policy_sha256,
       o.payload->'airflow_audit'->>'event' AS airflow_audit_event,
       o.payload->'airflow_audit'->>'event_log_id' AS airflow_audit_id,
       nullif(e.task_id,'') AS task_id,
       CASE WHEN e.task_id<>'' THEN e.map_index END AS map_index,
       CASE WHEN e.task_id<>'' THEN e.try_number END AS try_number,
       o.payload->>'source' AS source
FROM control.alert_event e JOIN control.alert_outbox o ON o.alert_id=e.event_id
LEFT JOIN control.alert_delivery d USING(alert_id);
