"""P20 vuelve a solicitar un corte aprobado por los productores Silver."""

from pathlib import Path
from uuid import UUID

import httpx

from ..processing.plans import digest

DAG = "financial_reconciliation"
API = "http://airflow-api-server:8080"


def recover_run(api, cut):
    if set(cut) != {"payments", "settlements"}:
        raise ValueError("Corte financiero incompleto")
    cut = {name: str(UUID(key)) for name, key in cut.items()}
    conf = {"recovery_cut": cut}
    identity = digest(dict(consumer=DAG, version=1, cut=cut)).hex()
    key = "recovery__" + identity
    dag_path = f"/api/v2/dags/{DAG}"
    if api.get(dag_path).raise_for_status().json()["is_paused"]:
        return dict(dag_id=DAG, dag_run_id=None, state="paused", cut=cut)
    path = f"{dag_path}/dagRuns"
    response = api.post(path, json=dict(dag_run_id=key, logical_date=None, conf=conf))
    if response.status_code == 409:
        response = api.get(f"{path}/{key}")
    result = response.raise_for_status().json()
    if (result["dag_id"], result["dag_run_id"], result["conf"]) != (DAG, key, conf):
        raise ValueError("La ejecución recuperada no corresponde al corte")
    if result["state"] == "failed":
        raise RuntimeError(f"La recuperación {key} requiere reintento autorizado")
    return dict(dag_id=DAG, dag_run_id=key, state=result["state"], cut=cut)


def reconcile(cut):
    password = Path("/run/secrets/airflow_recovery").read_text().strip()
    with httpx.Client(base_url=API, trust_env=False, timeout=8) as api:
        auth = api.post(
            "/auth/token", json=dict(username="financial_recovery", password=password)
        ).raise_for_status()
        api.headers["Authorization"] = "Bearer " + auth.json()["access_token"]
        return recover_run(api, cut)
