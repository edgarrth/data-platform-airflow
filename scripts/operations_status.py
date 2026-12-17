"""Consultar O01 por la API de Airflow y comprobar el acuse HTTP local."""

import argparse
import json
from datetime import UTC, datetime
from urllib.parse import quote
from uuid import UUID

import httpx

from scripts.evidence import ROOT

PRIVATE = ROOT / ".secrets/platform"
OPERATIONS = "/api/v2/dags/mesh_operations_control/dagRuns"


def alert_status(api, alert):
    receipt = api.get(f"/lab/ops/alerts/{alert}").raise_for_status().json()
    if (
        receipt["alert_id"] != str(alert)
        or len(bytes.fromhex(receipt["payload_sha256"])) != 32
        or datetime.fromisoformat(receipt["received_at"]).utcoffset() is None
    ):
        raise ValueError("Acuse local incompatible")
    return receipt


def mesh_status(api):
    rows = api.get(OPERATIONS, params={"limit": 5, "order_by": "-run_after"})
    runs = rows.raise_for_status().json()["dag_runs"]
    if not runs:
        raise ValueError("O01 aún no tiene ejecuciones")
    for run in runs:
        key = quote(run["dag_run_id"], safe="")
        xcom = api.get(f"{OPERATIONS}/{key}/taskInstances/collect_state/xcomEntries/return_value")
        if xcom.status_code == 404:
            continue
        result = xcom.raise_for_status().json()["value"]
        if isinstance(result, str):
            result = json.loads(result)
        as_of = datetime.fromisoformat(result["as_of"])
        publication = api.get(
            f"{OPERATIONS}/{key}/taskInstances/dispatch_and_report/xcomEntries/return_value"
        )
        references = None
        if publication.is_success:
            value = publication.json()["value"]
            references = json.loads(value) if isinstance(value, str) else value
        return {
            **result,
            "report": references,
            "report_lookup_http": publication.status_code,
            "latest_run": runs[0]["dag_run_id"],
            "latest_state": runs[0]["state"],
            "observed_run": run["dag_run_id"],
            "age_seconds": round((datetime.now(UTC) - as_of).total_seconds(), 3),
        }
    raise ValueError("O01 aún no produjo un informe consultable")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--alert", type=UUID)
    args = parser.parse_args()
    try:
        if args.alert:
            token = (PRIVATE / "runtime/ops_alert_token").read_text().strip()
            with httpx.Client(base_url="http://127.0.0.1:8000", trust_env=False, timeout=10) as api:
                api.headers["Authorization"] = "Bearer " + token
                result = alert_status(api, args.alert)
        else:
            password = (PRIVATE / "airflow/airflow_observer").read_text().strip()
            with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=10) as api:
                auth = api.post("/auth/token", json=dict(username="observer", password=password))
                api.headers["Authorization"] = (
                    "Bearer " + auth.raise_for_status().json()["access_token"]
                )
                result = mesh_status(api)
    except httpx.HTTPStatusError as exc:
        parser.exit(1, f"La consulta operativa devolvió HTTP {exc.response.status_code}\n")
    except (httpx.RequestError, OSError, ValueError, KeyError) as exc:
        parser.exit(1, f"Consulta operativa incompleta ({type(exc).__name__})\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
