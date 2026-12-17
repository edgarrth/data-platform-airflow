"""Observa disparos nativos y el recorrido financiero de un laboratorio aislado."""

import argparse
import os
import re
import time
from contextlib import ExitStack
from datetime import UTC, datetime
from urllib.parse import quote

import httpx

from scripts import initial_windows
from scripts.coordinated_backup import drain_dags, schedule
from scripts.demo import EVENTS, Airflow, exercise
from scripts.evidence import ROOT, record
from scripts.financial_trial import STAGES
from scripts.master_checks import task_value
from scripts.pool_usage import pages
from scripts.sftp_completion import committed

SFTP = ("settlements_ingestion", "fees_sftp_ingestion", "adjustments_sftp_ingestion")
SCHEDULED = (
    "sftp_arrival_discovery",
    "authorizations_incremental_load",
    "master_data_ingestion",
    "disputes_ingestion",
    "customer_fx_api_ingestion",
    "metadata_inventory",
    "metadata_lineage_sync",
    "metadata_quality_sync",
    "metadata_governance_sync",
)
SOURCE_DAGS = set(SCHEDULED[1:5])
CATALOG = SCHEDULED[-4:]
REST = "customer_fx_api_ingestion"
REST_CUSTOMERS = "extract.fetch_profiles"
ALLOWED = {name: "scheduled" for name in SCHEDULED}
ALLOWED.update(
    {name: "asset_triggered" for stage in STAGES for name in stage if name not in ALLOWED}
)
ALLOWED.update(dict.fromkeys(SFTP, "asset_triggered"))
WITNESSES = {
    "reference_data_processing": "publish.confirm",
    "authorizations_silver": "publish.confirm",
    "payments_silver": "publish.confirm",
    "settlements_silver": "publish.confirm",
    "disputes_silver": "publish.confirm",
    "financial_reconciliation": "confirm_publication",
    "financial_gold_build": "publish_candidate_manifest",
    "gold_iceberg_publication": "emit_asset",
    "semantic_model_build": "publish_candidate_manifest",
    "semantic_publication": "smoke_read_only",
    "settlement_export": "transfer_and_verify_receipt",
    "master_data_ingestion": "publish.emit_asset",
    REST: "emit_asset",
    **dict.fromkeys(CATALOG, "record_evidence"),
}


def run_path(dag, identity):
    return f"/{dag}/dagRuns/{quote(identity, safe='')}"


def tasks(api, dag, identity):
    return {
        t["task_id"]: t["state"]
        for t in api.request("GET", run_path(dag, identity) + "/taskInstances")["task_instances"]
    }


def seek(api, dag, since):
    rows = api.runs(dag)
    if dag == REST:
        rows = sorted(rows, key=lambda row: row["start_date"] or "")
    for row in rows:
        if (
            row["state"] != "success"
            or row["run_type"] != ALLOWED[dag]
            or not row["start_date"]
            or datetime.fromisoformat(row["start_date"]) < since
        ):
            continue
        if dag in SFTP and not committed(api, dag, row):
            continue
        if dag in WITNESSES and tasks(api, dag, row["dag_run_id"]).get(WITNESSES[dag]) != "success":
            continue
        if dag in CATALOG:
            path = "/api/v2/dags" + run_path(dag, row["dag_run_id"]) + "/taskInstances"
            try:
                evidence = task_value(api.client, path, "record_evidence")
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code != 404:
                    raise
                continue
            if not isinstance(evidence, dict) or not evidence.get("release"):
                continue
        return {
            name: row[name]
            for name in (
                "dag_run_id",
                "run_type",
                "logical_date",
                "data_interval_start",
                "data_interval_end",
                "queued_at",
                "start_date",
                "end_date",
                "state",
            )
        }
    return None


def absent_file(api, timeout):
    dag = SFTP[0]
    run = api.run(dag, {"expected_file": "settlements_19000101_absent-demo.csv"})
    deadline = time.monotonic() + timeout
    first_observed = None
    while time.monotonic() < deadline:
        state = tasks(api, dag, run)
        if state.get("receive.wait_for_expected_file") == "deferred" and first_observed is None:
            first_observed = time.monotonic()
        overall = api.request("GET", run_path(dag, run))["state"]
        if overall in ("success", "failed"):
            if (
                first_observed is None
                or time.monotonic() - first_observed < 45
                or state.get("receive.wait_for_expected_file") not in ("failed", "skipped")
                or state.get("publish.commit_bronze") == "success"
            ):
                raise ValueError("La ausencia SFTP no acreditó espera diferible y falta de commit")
            return dict(dag_run_id=run, saw_deferred=True, bronze_committed=False, state=overall)
        time.sleep(2)
    raise TimeoutError("La variante de archivo ausente no terminó")


def rest_recovery(api, run):
    path = run_path(REST, run) + "/taskInstances"
    attempts = api.request("GET", f"{path}/{REST_CUSTOMERS}/tries")["task_instances"]
    retries = (
        api.client.get(
            "/api/v2/eventLogs",
            params=dict(dag_id=REST, task_id=REST_CUSTOMERS, run_id=run, event="up_for_retry"),
        )
        .raise_for_status()
        .json()["event_logs"]
    )
    observed = task_value(api.client, "/api/v2/dags" + path, "verify_responses")
    by_route = {row["route"]: row for row in observed}
    publication = task_value(api.client, "/api/v2/dags" + path, "commit_bronze")
    asset = task_value(api.client, "/api/v2/dags" + path, "emit_asset")
    if (
        [(row["try_number"], row["state"]) for row in attempts] != [(1, "failed"), (2, "success")]
        or [row["try_number"] for row in retries] != [1]
        or not all(row["start_date"] and row["end_date"] for row in attempts)
        or not (
            datetime.fromisoformat(attempts[0]["start_date"])
            < datetime.fromisoformat(attempts[0]["end_date"])
            < datetime.fromisoformat(attempts[1]["start_date"])
            < datetime.fromisoformat(attempts[1]["end_date"])
        )
        or set(by_route) != {"customers", "fx-rates"}
        or by_route["customers"]["retries"] != 1
        or any(row["count"] <= 0 for row in by_route.values())
        or publication != asset
        or not re.fullmatch(r"[a-f0-9]{64}", publication["sha256"])
    ):
        raise ValueError("P08 no recuperó el intento HTTP y la publicación esperados")
    events = [
        row
        for row in pages(api.client, "/api/v2/assets/events", "asset_events")
        if row["source_dag_id"] == REST
        and row["source_run_id"] == run
        and row["source_task_id"] == "emit_asset"
    ]
    if len(events) != 1:
        raise ValueError("P08 debe emitir exactamente un evento por la publicación recuperada")
    return dict(
        status="PASS",
        run=run,
        retry_event=retries[0]["event_log_id"],
        attempts=[
            {key: row[key] for key in ("try_number", "state", "start_date", "end_date")}
            for row in attempts
        ],
        asset_event=events[0]["id"],
        sha256=publication["sha256"],
        routes=by_route,
    )


def observe(api, timeout):
    since = datetime.now(UTC)
    expected = set(ALLOWED)
    rows = {d["dag_id"]: d for d in api.request("GET", "", params={"limit": 100})["dags"]}
    if not expected <= rows.keys():
        raise ValueError("Inventario de Airflow incompleto")
    pending_catalog = {dag for dag in CATALOG if rows[dag]["is_paused"]}
    results = {}
    expect_rest_retry = bool(os.getenv("SOURCE_FAULTS"))
    with ExitStack() as stack:
        if not any(row["state"] == "success" for row in api.runs("authorizations_full_load")):
            exercise(api, ["authorizations_full_load"], timeout)
        for dag in reversed(ALLOWED):
            if dag not in CATALOG and rows[dag]["is_paused"]:
                api.pause(dag, False)
                stack.callback(api.pause, dag, True)
        deadline = time.monotonic() + timeout
        while expected and time.monotonic() < deadline:
            for dag in sorted(expected - pending_catalog):
                evidence = seek(api, dag, since)
                if evidence:
                    if dag in SCHEDULED:
                        evidence["next_run_after"] = api.request("GET", "/" + dag)[
                            "next_dagrun_run_after"
                        ]
                    if expect_rest_retry and dag == REST:
                        try:
                            evidence["rest_recovery"] = rest_recovery(api, evidence["dag_run_id"])
                        except (ValueError, KeyError, httpx.HTTPError) as exc:
                            evidence["rest_recovery"] = dict(
                                status="FAILED", error=type(exc).__name__
                            )
                    results[dag] = evidence
                    expected.remove(dag)
                    print(dag, evidence["run_type"], "confirmado", flush=True)
                    if dag == "financial_gold_build":
                        for catalog_dag in sorted(pending_catalog):
                            api.pause(catalog_dag, False)
                            stack.callback(api.pause, catalog_dag, True)
                        pending_catalog.clear()
                    if dag in SOURCE_DAGS:
                        schedule(api, dag, "draining")
                        if not rows[dag]["is_paused"]:
                            stack.callback(api.pause, dag, False)
            if expected:
                time.sleep(8)
        if expected:
            raise TimeoutError("Disparos nativos pendientes " + ", ".join(sorted(expected)))
        windows = initial_windows.wait(api, EVENTS, since, deadline)
        record("initial-windows", dict(status="PASS", windows=windows))
        negative = absent_file(api, min(timeout, 600))
        drain_dags(api, [dag for dag in ALLOWED if rows[dag]["is_paused"]], time.monotonic() + 600)
    return dict(
        status="PASS",
        dags=results,
        negative=negative,
        schedules={name: rows[name]["timetable_summary"] for name in results},
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=int, default=4500)
    args = parser.parse_args()
    project = os.getenv("COMPOSE_PROJECT_NAME", "")
    if (
        not re.fullmatch(r"edep-test-[a-f0-9]{16}", project)
        or os.getenv("DEMO_SCHEDULES") != "true"
    ):
        parser.error("El escenario requiere un proyecto aislado y calendarios de demostración")
    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20) as client:
        report = observe(Airflow(client), args.timeout)
    record("airflow-demo", dict(status="PASS", dags=report["dags"]))
    print(record("mesh-demo", dict(project=project, **report)).relative_to(ROOT))


if __name__ == "__main__":
    main()
