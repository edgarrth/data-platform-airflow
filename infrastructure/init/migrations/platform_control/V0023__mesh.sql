CREATE TABLE control.mesh_run (
 dag_id text NOT NULL,run_id text NOT NULL,mesh text NOT NULL,run_type text NOT NULL,
 scheduled_at timestamptz,started_at timestamptz,finished_at timestamptz,state text NOT NULL,
 url text NOT NULL,observed_at timestamptz NOT NULL DEFAULT clock_timestamp(),PRIMARY KEY(dag_id,run_id)
);
CREATE TABLE control.alert_event (
 event_id uuid PRIMARY KEY,dag_id text NOT NULL,run_id text NOT NULL,reason text NOT NULL,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),resolved_at timestamptz,acknowledged_at timestamptz,
 UNIQUE(dag_id,run_id,reason), FOREIGN KEY(dag_id,run_id) REFERENCES control.mesh_run
);
CREATE VIEW ops_reporting.mesh AS SELECT *,extract(epoch FROM started_at-scheduled_at) schedule_lag_seconds,
 extract(epoch FROM coalesce(finished_at,clock_timestamp())-started_at) elapsed_seconds FROM control.mesh_run;
CREATE VIEW ops_reporting.alerts AS
 SELECT a.event_id,m.mesh,a.dag_id,a.run_id,a.reason,a.created_at,a.resolved_at,a.acknowledged_at,m.url
 FROM control.alert_event a JOIN control.mesh_run m USING(dag_id,run_id);
CREATE TABLE control.retention_approval(
 approval_id uuid PRIMARY KEY,scope text NOT NULL CHECK(scope='LAB_REPORTS'),cutoff timestamptz NOT NULL,
 approved_by text NOT NULL CHECK(length(approved_by)>0),valid_until timestamptz NOT NULL,applied_at timestamptz
);
CREATE FUNCTION control.apply_retention(approval uuid) RETURNS integer LANGUAGE plpgsql
SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE cutoff_at timestamptz;
DECLARE affected integer;
BEGIN
 UPDATE control.retention_approval SET applied_at=clock_timestamp() WHERE approval_id=approval AND applied_at IS NULL
   AND valid_until>clock_timestamp() AND cutoff<clock_timestamp()-interval '90 days'
   RETURNING cutoff INTO cutoff_at;
 IF NOT FOUND THEN RAISE EXCEPTION 'Autorización de retención ausente o vencida'; END IF;
 DELETE FROM control.operation_report WHERE process='P19' AND observed_at<cutoff_at AND results->>'dry_run'='true';
 GET DIAGNOSTICS affected = ROW_COUNT;
 RETURN affected;
END $$;
REVOKE ALL ON FUNCTION control.apply_retention(uuid) FROM PUBLIC;
