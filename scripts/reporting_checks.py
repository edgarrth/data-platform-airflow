"""Auditoría de la conexión de Grafana y del estado inicial de ML en G6."""

import hashlib
import json

from scripts.evidence import ROOT

# pg_settings incluye una interfaz estándar para opciones de la sesión actual.
# Registrar su permiso aparte de las escrituras sobre relaciones de la aplicación.
QUERY = """
BEGIN READ ONLY;
SELECT json_build_object(
 'reader',current_user,
 'privileged', (SELECT rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls
    FROM pg_roles WHERE rolname=current_user),
 'sequences', EXISTS(SELECT FROM pg_class WHERE CASE WHEN relkind='S'
    THEN has_sequence_privilege(oid,'USAGE,SELECT,UPDATE') ELSE false END),
 'databases',(SELECT json_agg(datname ORDER BY datname) FROM pg_database
    WHERE datallowconn AND has_database_privilege(oid,'CONNECT')),
 'create_schema',has_database_privilege(current_database(),'CREATE,TEMP'),
 'create_objects',EXISTS(SELECT FROM pg_namespace WHERE has_schema_privilege(oid,'CREATE')),
 'session_settings',has_table_privilege('pg_catalog.pg_settings','UPDATE'),
 'writes',EXISTS(SELECT FROM pg_class WHERE oid<>'pg_catalog.pg_settings'::regclass
    AND relkind IN ('v','r','m','f','p')
    AND has_table_privilege(oid,'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')),
 'readable',(SELECT json_agg(nspname||'.'||relname ORDER BY nspname,relname) FROM pg_class c
    JOIN pg_namespace n ON c.relnamespace=n.oid WHERE relkind IN ('v','r','p','m','f')
    AND nspname NOT IN ('pg_catalog','information_schema') AND has_table_privilege(c.oid,'SELECT')),
 'extra_columns',EXISTS(SELECT FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid
    WHERE n.nspname NOT IN ('pg_catalog','information_schema') AND c.relkind IN ('v','r','p','m','f')
    AND ((has_any_column_privilege(c.oid,'SELECT') AND NOT has_table_privilege(c.oid,'SELECT'))
    OR has_any_column_privilege(c.oid,'INSERT,UPDATE,REFERENCES'))),
 'extra_schemas',EXISTS(SELECT FROM pg_namespace WHERE nspname NOT LIKE 'pg_%'
    AND nspname NOT IN ('information_schema','public','ops_reporting') AND has_schema_privilege(oid,'USAGE')),
 'definers',EXISTS(SELECT FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
    WHERE n.nspname NOT IN ('pg_catalog','information_schema') AND p.prosecdef
    AND has_schema_privilege(n.oid,'USAGE') AND has_function_privilege(p.oid,'EXECUTE')),
 'non_views',EXISTS(SELECT FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid
    WHERE n.nspname='ops_reporting' AND c.relkind IN ('r','p','m','f') AND has_table_privilege(c.oid,'SELECT')),
 'memberships',(SELECT count(*) FROM pg_auth_members WHERE member=current_user::regrole),
 'score_columns',(SELECT count(*) FROM information_schema.columns WHERE table_schema='ops_reporting'
    AND column_name IN ('score','source_id','customer_id','transaction_id')),
 'individual_scores',has_table_privilege((SELECT c.oid FROM pg_class c JOIN pg_namespace n
    ON c.relnamespace=n.oid WHERE nspname='ml_control' AND relname='prediction'),'SELECT'),
 'candidates',(SELECT count(*) FROM ops_reporting.ml_status),
 'evaluations',(SELECT count(*) FROM ops_reporting.ml_evaluation),
 'batches',(SELECT count(*) FROM ops_reporting.batch_scores),
 'alerts',(SELECT count(*) FROM ops_reporting.model_alert_state),
 'unique_prediction_index',EXISTS(SELECT FROM pg_index i
    JOIN pg_class p ON p.oid=i.indrelid JOIN pg_namespace n ON p.relnamespace=n.oid
    JOIN pg_class idx ON idx.oid=i.indexrelid
    WHERE n.nspname='ml_control' AND p.relname='prediction' AND idx.relname='prediction_source'
    AND i.indisvalid AND i.indisunique));
ROLLBACK;
"""

VIEWS = {
    "alert_delivery_summary",
    "alerts",
    "batch_scores",
    "catalog",
    "components",
    "deliveries",
    "execution",
    "experiments",
    "flink_runtime",
    "freshness",
    "mesh",
    "ml_evaluation",
    "ml_status",
    "model_alert_state",
    "operations",
    "quality",
    "quality_demo_phase_matrix",
    "quality_dimension_history",
    "quality_rule_evaluation_detail",
    "reconciliation",
    "risk_publications",
    "seed",
    "silver",
    "stream",
    "transport_incidents",
}


def evaluate(data):
    permissions = (
        data["new_view_denied"] is True
        and data["revoked_stale_grant"] is True
        and data["log_count"] > 0
        and data["final_logs"] > 0
        and data["task_logs"] > 0
        and data["secrets_checked"] > 0
        and data["column_denied"] is True
        and data["reader"] == "grafana_reader"
        and data.get("datasource_identity") == ["grafana_reader", "platform_control"]
        and data["databases"] == ["platform_control"]
        and set(data["readable"]) == {"ops_reporting." + name for name in VIEWS}
        and data["score_columns"] == data["memberships"] == 0
        and all(
            data[key] is False
            for key in (
                "privileged",
                "sequences",
                "non_views",
                "extra_columns",
                "extra_schemas",
                "definers",
                "secret_in_final_logs",
                "writes",
                "create_schema",
                "create_objects",
                "individual_scores",
                "secret_in_zip",
                "secret_in_startup_logs",
            )
        )
    )
    empty = data["unique_prediction_index"] is True and all(
        data[key] == 0 for key in ("candidates", "evaluations", "batches", "alerts")
    )
    return {"AT-121": empty, "AT-122": permissions}


def inspect(work, dc, invoke):
    data = json.loads(
        invoke(
            [
                *dc,
                "exec",
                "-T",
                "postgres-platform",
                "psql",
                "-XAtq",
                "-v",
                "ON_ERROR_STOP=1",
                "-U",
                "grafana_reader",
                "-d",
                "platform_control",
                "-c",
                QUERY,
            ]
        )
    )
    grants = (work / "infrastructure/init/grafana_readonly.sql").read_text()
    probe = (
        """
        BEGIN;
        SET LOCAL lock_timeout='3s';
        CREATE VIEW ops_reporting.g6_unreviewed AS SELECT 1 AS test_value;
        SELECT NOT has_table_privilege('grafana_reader','ops_reporting.g6_unreviewed','SELECT');
        GRANT SELECT(test_value) ON ops_reporting.g6_unreviewed TO grafana_reader;
        SELECT has_any_column_privilege('grafana_reader','ops_reporting.g6_unreviewed','SELECT')
            AND NOT has_table_privilege('grafana_reader','ops_reporting.g6_unreviewed','SELECT');
        GRANT SELECT ON ops_reporting.g6_unreviewed TO grafana_reader;
        """
        + grants
        + """
        SELECT NOT has_table_privilege('grafana_reader','ops_reporting.g6_unreviewed','SELECT');
        SELECT NOT has_any_column_privilege(\'grafana_reader\',\'ops_reporting.g6_unreviewed\',\'SELECT\');
        ROLLBACK;
        """
    )
    checks = invoke(
        [
            *dc,
            "exec",
            "-T",
            "postgres-platform",
            "psql",
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            "postgres",
            "-d",
            "platform_control",
            "-c",
            probe,
        ]
    ).splitlines()
    data["new_view_denied"] = checks[:1] == ["t"]
    data["column_denied"] = checks[1:2] == ["t"] and checks[3:] == ["t"]
    data["revoked_stale_grant"] = checks[2:3] == ["t"]
    secret = (work / ".secrets/platform/source/metrics").read_bytes().strip()
    if len(secret) < 32:
        raise ValueError("Credencial del lector sin provisionar")
    candidate = ROOT / "artifacts/release/edep-airflow-poc-0.1.0-candidate.zip"
    audit = json.loads(candidate.with_suffix(".zip.audit.json").read_text())
    data["secrets_checked"] = (
        audit["checked"]
        if audit["found"] is False
        and audit["candidate"] == hashlib.sha256(candidate.read_bytes()).hexdigest()
        else 0
    )
    data["secret_in_zip"] = audit["found"]
    data["secret_in_startup_logs"] = False
    paths = [
        work / "runtime.log",
        work / "supervisor.log",
        *(work / "artifacts/host").glob("*.log"),
    ]
    for path in paths:
        with path.open("rb") as stream:
            if any(secret in row for row in stream):
                data["secret_in_startup_logs"] = True
                break
    data["log_count"] = sum(p.stat().st_size > 0 for p in paths)
    return data


def final_logs(work, dc, invoke, host):
    secret = (work / ".secrets/platform/source/metrics").read_bytes().strip()
    if len(secret) < 32:
        raise ValueError("Credencial inválida")
    runtime = work / "runtime.log"
    files = [runtime]
    if host:
        base = work / "artifacts/host"
        for log in ("airflow-api-server.log", "spark-streaming.log"):
            if not (base / log).stat().st_size:
                raise ValueError("Falta registro de aplicación")
        files.extend([work / "supervisor.log", *base.glob("*.log")])
        tasks = [
            f
            for f in (base / "airflow/logs").rglob("*.log")
            if f.is_file() and f.stat().st_size and not f.is_symlink()
        ]
        files.extend(tasks)
        count = sum(f.match("attempt=*.log") for f in tasks)
        leaked = False
    else:
        script = """
import sys,json
from pathlib import Path
key=sys.stdin.buffer.read()
count=0
found=False
for path in Path("/opt/airflow/logs").rglob("*.log"):
    if path.is_file() and path.stat().st_size and not path.is_symlink():
        with path.open("rb") as stream:
            if any(key in row for row in stream):
                found=True
        count+=int(path.match("attempt=*.log"))
print(json.dumps([count,found]))
"""
        count, leaked = json.loads(
            invoke(
                [*dc, "exec", "-T", "airflow-worker", "python", "-B", "-c", script],
                180,
                stdin=secret.decode(),
            )
        )
    total = 0
    for path in files:
        if path.stat().st_size:
            total += 1
            with path.open("rb") as stream:
                if any(secret in line for line in stream):
                    leaked = True
    return dict(
        final_logs=total if runtime.stat().st_size else 0,
        task_logs=count,
        secret_in_final_logs=leaked,
    )
