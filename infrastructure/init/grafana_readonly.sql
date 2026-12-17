-- AT-122. Las vistas nuevas requieren revisión antes de exponerse a Grafana.
REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA ops_reporting FROM grafana_reader;
GRANT USAGE ON SCHEMA ops_reporting TO grafana_reader;
GRANT SELECT ON
    ops_reporting.alert_delivery_summary,
    ops_reporting.alerts,
    ops_reporting.batch_scores,
    ops_reporting.catalog,
    ops_reporting.components,
    ops_reporting.deliveries,
    ops_reporting.execution,
    ops_reporting.experiments,
    ops_reporting.flink_runtime,
    ops_reporting.freshness,
    ops_reporting.mesh,
    ops_reporting.ml_evaluation,
    ops_reporting.ml_status,
    ops_reporting.model_alert_state,
    ops_reporting.operations,
    ops_reporting.quality,
    ops_reporting.quality_demo_phase_matrix,
    ops_reporting.quality_dimension_history,
    ops_reporting.quality_rule_evaluation_detail,
    ops_reporting.reconciliation,
    ops_reporting.risk_publications,
    ops_reporting.seed,
    ops_reporting.silver,
    ops_reporting.stream,
    ops_reporting.transport_incidents
TO grafana_reader;
