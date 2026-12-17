"""Política O01 para incidentes de ejecución observables por API de Airflow."""

import hashlib
import json
import logging
import re
from pathlib import Path
from urllib.parse import quote

import httpx
import yaml
from pe.axiz.data_engineering.operations.airflow_api import reader
from psycopg.types.json import Jsonb

VARIABLE = "edep_alert_policies"
CONFIG = Path("/opt/edep/pipelines-config")
EVENT_TYPES = {
    "FAILED": "DAG_FAILED",
    "LONG_RUNNING": "RUN_LATE",
    "TASK_FAILED": "TASK_FAILED",
    "TASK_RETRY": "TASK_RETRY",
    "EXPECTED_RUN_MISSING": "EXPECTED_RUN_MISSING",
    "INPUT_OVERDUE": "INPUT_OVERDUE",
}
OPTIONS = {"enabled", "events", "severity", "expected_finish_minutes"}
RULE_OPTIONS = OPTIONS | {"notify_on_retry_after", "input_grace_minutes"}
LOGGER = logging.getLogger(__name__)


def validate_options(values):
    if "enabled" in values and type(values["enabled"]) is not bool:
        raise ValueError("enabled debe ser booleano")
    if "events" in values:
        events = values["events"]
        if (
            not isinstance(events, list)
            or not all(isinstance(event, str) and event in EVENT_TYPES.values() for event in events)
            or len(set(events)) != len(events)
        ):
            raise ValueError("Eventos operativos inválidos")
    if "severity" in values and values["severity"] not in ("INFO", "WARN", "ERROR", "CRITICAL"):
        raise ValueError("Severidad inválida")
    for option in ("expected_finish_minutes", "input_grace_minutes"):
        if option in values:
            deadline = values[option]
            if type(deadline) is not int or not 1 <= deadline <= 1440:
                raise ValueError("Plazo fuera del rango permitido")
    if "notify_on_retry_after" in values:
        attempt = values["notify_on_retry_after"]
        if type(attempt) is not int or not 1 <= attempt <= 20:
            raise ValueError("Umbral de reintentos fuera del rango permitido")


class Policy:
    def __init__(self, document, registry):
        if not isinstance(document, dict) or set(document) != {"version", "defaults", "rules"}:
            raise ValueError("Estructura de política inválida")
        if type(document["version"]) is not int or not 1 <= document["version"] <= 2**31 - 1:
            raise ValueError("Versión de política inválida")
        defaults, rules = document["defaults"], document["rules"]
        if not isinstance(defaults, dict) or not OPTIONS <= defaults.keys() <= RULE_OPTIONS:
            raise ValueError("Faltan opciones generales de alertas")
        if not isinstance(rules, list) or len(rules) > 100:
            raise ValueError("Reglas de alertas inválidas")
        validate_options(defaults)
        meshes = {mesh for allowed in registry.values() for mesh in allowed}
        allowed = {"mesh": meshes, "dag_id": registry}
        overrides = {"mesh": {}, "dag_id": {}}
        task_rules = {}
        for rule in rules:
            if not isinstance(rule, dict):
                raise ValueError("Regla de alertas inválida")
            scopes = set(rule) - RULE_OPTIONS
            settings = {key: rule[key] for key in set(rule) & RULE_OPTIONS}
            if not settings:
                raise ValueError("Regla de alertas sin opciones")
            validate_options(settings)
            if scopes == {"dag_id", "task_id"}:
                dag_id, task_id = rule["dag_id"], rule["task_id"]
                if (
                    not isinstance(dag_id, str)
                    or dag_id not in registry
                    or not isinstance(task_id, str)
                    or not re.fullmatch(r"[A-Za-z0-9_.-]{1,250}", task_id)
                    or (dag_id, task_id) in task_rules
                ):
                    raise ValueError("Tarea de alertas inválida o repetida")
                task_rules[(dag_id, task_id)] = settings
                continue
            if len(scopes) != 1:
                raise ValueError("Cada regla requiere un ámbito único")
            scope = next(iter(scopes))
            value = rule[scope]
            if (
                scope not in allowed
                or not isinstance(value, str)
                or value not in allowed[scope]
                or value in overrides[scope]
            ):
                raise ValueError("Ámbito de alertas inválido o repetido")
            overrides[scope][value] = settings
        self.document = document
        self.version = document["version"]
        self.sha256 = hashlib.sha256(
            json.dumps(document, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        self.effective = {}
        for dag, tags in registry.items():
            by_mesh = {}
            for mesh in tags:
                for key, value in overrides["mesh"].get(mesh, {}).items():
                    if key in by_mesh and by_mesh[key] != value:
                        raise ValueError("Reglas de alertas incompatibles en DAG con varias mallas")
                    by_mesh[key] = value
            self.effective[dag] = defaults | by_mesh | overrides["dag_id"].get(dag, {})
        self.task_rules = task_rules

    def task_settings(self, dag, task):
        return self.effective[dag] | self.task_rules.get((dag, task), {})

    def check_tasks(self):
        if self.task_rules:
            with reader() as api:
                for dag, task in self.task_rules:
                    api.get(
                        f"/api/v2/dags/{quote(dag, safe='')}/tasks/{quote(task, safe='')}"
                    ).raise_for_status()


def load(db, raw, run, config=CONFIG):
    registry = {
        row["dag_id"]: row["mesh"]
        for row in yaml.safe_load((config / "processing_registry.yaml").read_text())["dags"]
    }
    baseline = Policy(yaml.safe_load((config / "alert_policies.yaml").read_text()), registry)
    previous = db.execute(
        """SELECT results FROM control.operation_report WHERE process='O01_POLICY'
           ORDER BY observed_at DESC,run_id DESC LIMIT 1"""
    ).fetchone()
    try:
        if raw is not None and len(raw.encode()) > 32768:
            raise ValueError("Política demasiado grande")
        current = baseline if raw is None else Policy(json.loads(raw), registry)
        if not previous or previous[0]["sha256"] != current.sha256:
            current.check_tasks()
    except (ValueError, OSError, httpx.HTTPError, KeyError):
        LOGGER.error("Política de alertas inválida; se mantiene la última política válida")
        if previous:
            try:
                return Policy(previous[0]["policy"], registry), "INVALID_CONFIGURATION"
            except ValueError:
                LOGGER.error("La última política válida no corresponde al catálogo actual")
        return baseline, "INVALID_CONFIGURATION"
    if not previous or previous[0]["sha256"] != current.sha256:
        db.execute(
            """INSERT INTO control.operation_report(process,run_id,results)
               VALUES('O01_POLICY',%s,%s) ON CONFLICT(process,run_id) DO NOTHING""",
            (run, Jsonb(dict(sha256=current.sha256, policy=current.document))),
        )
    return current, "VALID"
