"""Auditoría de la conexión de Grafana y del estado inicial de ML en G6."""

import json
from zipfile import ZipFile

from scripts.evidence import ROOT

# pg_settings incluye una interfaz estándar para opciones de la sesión actual.
# Registrar su permiso aparte de las escrituras sobre relaciones de la aplicación.
QUERY = """
BEGIN READ ONLY;
SELECT json_build_object(
 'reader',current_user,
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
    "reconciliation",
    "risk_publications",
    "seed",
    "silver",
    "stream",
    "transport_incidents",
}


def evaluate(data):
    permissions = (
        data["reader"] == "grafana_reader"
        and data["databases"] == ["platform_control"]
        and set(data["readable"]) == {"ops_reporting." + name for name in VIEWS}
        and data["score_columns"] == data["memberships"] == 0
        and all(
            data[key] is False
            for key in (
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
    secret = (work / ".secrets/platform/source/metrics").read_bytes().strip()
    if len(secret) < 32:
        raise ValueError("Credencial del lector sin provisionar")
    with ZipFile(ROOT / "artifacts/release/edep-airflow-poc-0.1.0-candidate.zip") as archive:
        data["secret_in_zip"] = any(secret in archive.read(name) for name in archive.namelist())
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
    data["log_count"] = len(paths)
    return data
