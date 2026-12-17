"""Ejecuciones de diagnóstico en Airflow. Conserva la política de pausa de cada DAG."""

import argparse
import os
import re
import time
from contextlib import ExitStack
from datetime import UTC, datetime
from uuid import uuid4

import httpx

from scripts.evidence import ROOT, record
from scripts.sftp_completion import committed

FILES = (
    "settlements_ingestion",
    "fees_sftp_ingestion",
    "adjustments_sftp_ingestion",
    "sftp_arrival_discovery",
)
EVENTS = ("kafka_event_dispatch", "cdc_ingestion_reconciliation")
REFERENCES = ("master_data_ingestion", "customer_fx_api_ingestion")


class Airflow:
    def __init__(self, client):
        self.client = client
        self.authenticate()

    def authenticate(self):
        self.client.headers.pop("Authorization", None)
        password = (ROOT / ".secrets/platform/airflow/airflow_admin").read_text()
        result = self.client.post(
            "/auth/token", json={"username": "admin", "password": password}
        ).raise_for_status()
        self.client.headers["Authorization"] = "Bearer " + result.json()["access_token"]

    def request(self, method, path, **kwargs):
        route = "/api/v2/dags" + path
        result = self.client.request(method, route, **kwargs)
        if result.status_code == 401:
            self.authenticate()
            result = self.client.request(method, route, **kwargs)
        return result.raise_for_status().json()

    def pause(self, dag, value):
        self.request("PATCH", "/" + dag, json={"is_paused": value})

    def run(self, dag, conf=None, *, identity=None):
        identity = identity or "manual__demo_" + uuid4().hex
        body = dict(dag_run_id=identity, logical_date=None, conf=conf or {})
        self.request("POST", f"/{dag}/dagRuns", json=body)
        return identity

    def runs(self, dag):
        return self.request(
            "GET", f"/{dag}/dagRuns", params={"limit": 10, "order_by": "-start_date"}
        )["dag_runs"]


def drain(api, dags, deadline):
    """Espera las ejecuciones que el scheduler ya tomó al reactivar los DAG."""
    for dag in dags:
        while any(row["state"] in {"running", "queued"} for row in api.runs(dag)):
            if time.monotonic() >= deadline:
                raise TimeoutError("Ejecuciones concurrentes pendientes en " + dag)
            time.sleep(3)


def exercise(api, dags, timeout, *, conf=None, wait_for_windows=False, on_pending=None):
    inventory = {
        row["dag_id"]: row["is_paused"]
        for row in api.request("GET", "", params={"limit": 100})["dags"]
    }
    if not set(dags) <= inventory.keys():
        raise ValueError(f"DAGs no registrados: {sorted(set(dags) - inventory.keys())}")
    if not dags:
        raise ValueError("Sin DAGs seleccionados")
    if wait_for_windows and set(dags) != set(EVENTS):
        raise ValueError("La validación del corte inicial requiere P31 y C02")
    since = datetime.now(UTC)
    completed = {}
    with ExitStack() as stack:
        for dag in dags:
            if inventory[dag]:
                api.pause(dag, False)
                stack.callback(api.pause, dag, True)
        pending = {dag: api.run(dag, conf) if dag not in FILES + EVENTS else None for dag in dags}
        deadline = time.monotonic() + timeout
        while pending and time.monotonic() < deadline:
            for dag, identity in list(pending.items()):
                for row in api.runs(dag):
                    if identity and row["dag_run_id"] != identity:
                        continue
                    if not row["start_date"] or datetime.fromisoformat(row["start_date"]) < since:
                        continue
                    if dag in EVENTS and row["run_type"] != "asset_triggered":
                        continue
                    if row["state"] == "failed":
                        raise RuntimeError(f"Falló {dag} en {row['dag_run_id']}")
                    if row["state"] == "success":
                        if dag in FILES[:-1] and not committed(api, dag, row):
                            continue
                        completed[dag] = {
                            key: row[key]
                            for key in ("dag_run_id", "run_type", "start_date", "end_date", "state")
                        }
                        del pending[dag]
                        print(dag, row["run_type"], "confirmado", flush=True)
                        break
            if pending:
                if on_pending:
                    on_pending(api, pending)
                time.sleep(5)
        if pending:
            raise TimeoutError("Sin confirmación de " + ", ".join(pending))
        if wait_for_windows:
            from scripts import initial_windows

            windows = initial_windows.wait(api, dags, since, deadline)
            record("initial-windows", dict(status="PASS", windows=windows))
        drain(api, [dag for dag in dags if inventory[dag]], deadline)
    return completed


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("dags", nargs="*", default=None)
    parser.add_argument("--timeout", type=int, default=720)
    parser.add_argument(
        "--wait-for-windows",
        action="store_true",
        help="Mantener P31 y C02 habilitados hasta reconciliar toda la semilla inicial.",
    )
    parser.add_argument(
        "--risk-history",
        action="store_true",
        help="Procesar el historial de riesgo de las etapas P06, P07, P09, P27, P16 y P26",
    )
    parser.add_argument("--observe-sftp-throughout", action="store_true")
    opts = parser.parse_args()
    if opts.observe_sftp_throughout and (
        opts.dags
        or opts.risk_history
        or opts.wait_for_windows
        or not re.fullmatch(r"edep-test-[a-f0-9]{16}", os.getenv("COMPOSE_PROJECT_NAME", ""))
    ):
        parser.error("La observación continua durante la suite requiere el laboratorio aislado")
    if opts.risk_history and (
        not opts.dags
        or set(opts.dags)
        - {
            "master_data_ingestion",
            "disputes_ingestion",
            "reference_data_processing",
            "disputes_silver",
            "financial_gold_build",
            "gold_iceberg_publication",
        }
    ):
        parser.error("Se requieren los DAG propietarios del historial.")
    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20) as client:
        api = Airflow(client)
        if opts.observe_sftp_throughout:
            dag = FILES[-1]
            if api.request("GET", "/" + dag)["is_paused"]:
                api.pause(dag, False)
            print(
                record("sftp-observation-start", dict(dag=dag, status="ENABLED")).relative_to(ROOT)
            )
            return
        dags = opts.dags
        if not dags:
            # Una repetición sin nuevos archivos no debe esperar otro evento.
            initial = [
                name
                for name in FILES[:-1]
                if not any(committed(api, name, r) for r in api.runs(name))
            ]
            dags = [
                *initial,
                FILES[-1],
                *REFERENCES,
                "authorizations_incremental_load",
                "disputes_ingestion",
                "payments_stream_supervision",
                "cdc_connector_control",
            ]
            if not any(r["state"] == "success" for r in api.runs("authorizations_full_load")):
                exercise(api, ["authorizations_full_load"], opts.timeout)
        data = exercise(
            api,
            dags,
            opts.timeout,
            conf={"risk_history": True} if opts.risk_history else None,
            wait_for_windows=opts.wait_for_windows,
        )
    print(record("airflow-demo", dict(status="PASS", dags=data)).relative_to(ROOT))


if __name__ == "__main__":
    main()
