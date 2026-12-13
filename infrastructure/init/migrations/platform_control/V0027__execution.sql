CREATE OR REPLACE VIEW ops_reporting.execution AS
 SELECT dag_id,status,started_at,finished_at,data_interval_start,data_interval_end
 FROM control.pipeline_execution
 UNION ALL
 SELECT m.dag_id,upper(m.state),m.started_at,m.finished_at,NULL::timestamptz,NULL::timestamptz
 FROM control.mesh_run m
 WHERE NOT EXISTS (SELECT 1 FROM control.pipeline_execution p WHERE (p.dag_id,p.run_id)=(m.dag_id,m.run_id));
