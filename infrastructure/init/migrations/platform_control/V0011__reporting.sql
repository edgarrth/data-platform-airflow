CREATE SCHEMA ops_reporting;
REVOKE ALL ON SCHEMA ops_reporting FROM PUBLIC;
CREATE VIEW ops_reporting.stream AS
 SELECT dataset,record_count,opened_at,closed_at,reason,notified_at,consumed_at
 FROM control.stream_window;
CREATE VIEW ops_reporting.execution AS
 SELECT dag_id,status,started_at,finished_at,data_interval_start,data_interval_end
 FROM control.pipeline_execution;
CREATE VIEW ops_reporting.freshness AS
 SELECT dataset,target_type,status,committed_at FROM control.data_publication;
CREATE VIEW ops_reporting.quality AS
 SELECT p.created_at, p.layer,q.dimension,q.rule_id,q.status,q.evaluated,q.total,q.numerator
 FROM control.quality_result q JOIN control.quality_evaluation_plan p USING(plan_id);
CREATE VIEW ops_reporting.seed AS
 SELECT committed_at,counts FROM control.seed_manifest;
