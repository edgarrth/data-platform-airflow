"""Reglas editables del laboratorio. Grafana es el único emisor de correo."""

FOLDER = "edep-engineering"
CONTACT = "edep-ops-email"
ROUTE = dict(
    receiver=CONTACT,
    object_matchers=[["team", "=", "data-engineering"]],
    group_by=["grafana_folder", "alertname"],
    group_wait="10s",
    group_interval="1m",
    repeat_interval="4h",
)
SQL_RUNS = """WITH current_runs AS (
 SELECT DISTINCT ON (dag_id) dag_id, state, started_at,observed_at
 FROM ops_reporting.mesh WHERE started_at IS NOT NULL
 ORDER BY dag_id,started_at DESC,run_id DESC
)
SELECT now() AS time, count(*)::double precision AS value FROM current_runs
WHERE state='failed' OR (state='running' AND observed_at-started_at>interval '30 minutes')"""
SQL_MODELS = """SELECT now() AS time,count(*)::double precision AS value
FROM ops_reporting.model_alert_state WHERE state IN ('CRITICAL','DEGRADED')"""


def rule(uid, title, sql, dashboard):
    data_source = "edep-postgres-ops"

    def step(ref, src, **model):
        return dict(
            refId=ref,
            queryType="",
            relativeTimeRange={"from": 600 if ref == "A" else 0, "to": 0},
            datasourceUid=src,
            model=dict(refId=ref, intervalMs=1000, maxDataPoints=600, **model),
        )

    return dict(
        uid=uid,
        title=title,
        ruleGroup="edep-ops",
        folderUID=FOLDER,
        condition="C",
        data=[
            step(
                "A",
                data_source,
                datasource=dict(type="postgres", uid=data_source),
                rawQuery=True,
                format="time_series",
                rawSql=sql,
            ),
            step("B", "__expr__", type="reduce", expression="A", reducer="last"),
            step(
                "C",
                "__expr__",
                type="threshold",
                expression="B",
                conditions=[
                    dict(
                        type="query",
                        evaluator=dict(type="gt", params=[0]),
                        operator=dict(type="and"),
                        query=dict(params=["B"]),
                        reducer=dict(type="last", params=[]),
                    )
                ],
            ),
        ],
        noDataState="NoData",
        execErrState="Error",
        labels=dict(team="data-engineering", severity="error"),
        annotations=dict(
            summary=title,
            description="Revisar http://127.0.0.1:3000/d/"
            + dashboard
            + " y http://127.0.0.1:8080/dags",
        ),
        **{"for": "0s"},
    )


def provision(get, post, put):
    path = "/v1/provisioning/policies"
    policy = get(path)
    routes = policy.get("routes") or []
    if not any(row.get("receiver") == CONTACT for row in routes):
        put(path, {**policy, "routes": [*routes, ROUTE]})
    path = "/v1/provisioning/alert-rules"
    rules = {row["uid"] for row in get(path)}
    for spec in (
        rule(
            "edep-dag-terminal", "Fallos o retrasos de Airflow", SQL_RUNS, "edep-execution-timeline"
        ),
        rule(
            "edep-ml-health",
            "Degradación de modelos activos",
            SQL_MODELS,
            "edep-model-performance-risk",
        ),
    ):
        if spec["uid"] not in rules:
            post(path, spec)
    if not {"edep-dag-terminal", "edep-ml-health"} <= {row["uid"] for row in get(path)}:
        raise RuntimeError("Reglas operacionales ausentes")
