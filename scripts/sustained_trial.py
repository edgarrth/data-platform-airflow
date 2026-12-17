"""Mide una hora de carga real con los calendarios de referencia del laboratorio."""

import argparse
import json
import os
import re
import subprocess
import time
from collections import defaultdict
from dataclasses import asdict
from datetime import UTC, datetime
from math import ceil

import httpx
from pe.axiz.data_engineering.observability.capacity import SlotUse, measure_pool

from scripts import pool_usage, stream_rounds
from scripts.coordinated_backup import drain_dags
from scripts.demo import Airflow
from scripts.evidence import ROOT, record
from scripts.preflight import resources

HOUR = 3600
REFERENCE = {
    "sftp_arrival_discovery": 60,
    "payments_stream_supervision": 30,
    "mesh_operations_control": 30,
    "cdc_connector_control": 30,
    "metadata_inventory": 6,
    "metadata_lineage_sync": 12,
    "metadata_quality_sync": 12,
    "metadata_governance_sync": 1,
    "pipeline_recovery": 6,
    "authorizations_incremental_load": 4,
    "master_data_ingestion": 1,
    "disputes_ingestion": 1,
    "customer_fx_api_ingestion": 1,
    "ml_governance_sync": 1,
}
LOAD = (
    "settlements_ingestion",
    "fees_sftp_ingestion",
    "adjustments_sftp_ingestion",
    "settlements_silver",
    "financial_reconciliation",
    "financial_gold_build",
    "ml_feature_build",
)


def timestamp(value):
    return datetime.fromisoformat(value).timestamp() if value else None


def runtime_health(project):
    containers = subprocess.check_output(
        ["docker", "ps", "-q", "--filter", "label=com.docker.compose.project=" + project],
        text=True,
        timeout=20,
    ).split()
    if not containers:
        raise ValueError("El proyecto no tiene servicios en ejecución")
    template = (
        '{{index .Config.Labels "com.docker.compose.service"}} '
        "{{.Id}} {{.State.OOMKilled}} {{.RestartCount}}"
    )
    services = {}
    for line in subprocess.check_output(
        ["docker", "inspect", "--format", template, *containers], text=True, timeout=25
    ).splitlines():
        name, container, killed, restarts = line.split()
        if name in services:
            raise ValueError("Servicio duplicado durante la medición: " + name)
        services[name] = dict(container=container, oom=killed == "true", restarts=int(restarts))
    return services


def measure(tasks, observations, pools, begin):
    end = begin + HOUR
    scheduled = defaultdict(set)
    slots = defaultdict(list)
    delays = defaultdict(list)
    work = set()
    incomplete = []
    for row in tasks:
        due = timestamp(row["run_after"])
        if row["run_type"] == "scheduled" and due is not None and begin <= due < end:
            scheduled[row["dag_id"]].add(row["dag_run_id"])
        queue = timestamp(row["queued_when"])
        if queue is None or queue >= end or row["pool"] not in pools:
            continue
        finish = timestamp(row["end_date"])
        if finish is not None and finish <= begin:
            continue
        ready = timestamp(row["scheduled_when"])
        started = timestamp(row["start_date"])
        if ready is None or ready > queue or (finish is not None and finish <= queue):
            incomplete.append([row["dag_id"], row["dag_run_id"], row["task_id"]])
            continue
        uses = slots[row["pool"]]
        uses.extend(SlotUse(ready, queue, finish or end) for _ in range(row["pool_slots"]))
        if started is not None and begin <= started < end:
            delays[row["pool"]].append(started - ready)
            if row["state"] == "success":
                work.add((row["dag_id"], row["task_id"]))
    stats = {}
    for pool, definition in pools.items():
        try:
            result = asdict(measure_pool(slots[pool], begin, end, definition["slots"]))
        except ValueError:
            result = {"error": "Intervalos ausentes o incompatibles con los slots"}
        ordered = sorted(delays[pool])
        stats[pool] = {
            **result,
            "start_p95_seconds": ordered[ceil(len(ordered) * 0.95) - 1] if ordered else None,
            "start_p99_seconds": ordered[ceil(len(ordered) * 0.99) - 1] if ordered else None,
        }
    controls = {name: len(scheduled[name]) for name in REFERENCE}
    routes = pool_usage.route_summary([ob for ob in observations if ob["due"]], begin, end)
    queue_series = pool_usage.queue_series(tasks, pools, begin, end, include_retries=True)
    steady = {}
    for pool in pools:
        series = [row for row in queue_series if row["pool"] == pool]
        steady[pool] = all(
            max(row[metric] or 0 for row in series[-15:])
            <= max(row[metric] or 0 for row in series[:-15])
            for metric in ("depth", "oldest_pending_seconds")
        )
    witnesses = {
        "spark_gold": ("financial_gold_build", "build_dimensions_facts_marts") in work,
        "spark_ml": ("ml_feature_build", "freeze_point_in_time_features") in work,
        "sftp_transfer": ("settlements_ingestion", "receive.transfer_and_encrypt") in work,
        "sftp_revalidation": ("sftp_arrival_discovery", "rehash_committed_files") in work,
    }
    valid = (
        not incomplete
        and all("error" not in summary for summary in stats.values())
        and stats["control_plane"].get("occupancy", 1) <= 0.70
        and stats["light_io"].get("peak") == 2
        and all(controls[name] >= REFERENCE[name] for name in REFERENCE)
        and all(route["within_gap_budget"] for route in routes.values())
        and all(steady.values())
        and all(witnesses.values())
    )
    return dict(
        status="PASS" if valid else "FAILED",
        begin=datetime.fromtimestamp(begin, UTC).isoformat(),
        end=datetime.fromtimestamp(end, UTC).isoformat(),
        seconds=HOUR,
        scheduled=controls,
        expected=REFERENCE,
        pools=stats,
        routes=routes,
        witnesses=witnesses,
        incomplete=incomplete,
        queue=queue_series,
        after_hour_queue=pool_usage.queue_series(
            tasks, pools, end, end + 150, include_retries=True
        ),
        queue_recovery=steady,
    )


def observe(trial):
    api = trial.api
    dags = (*REFERENCE, *LOAD)
    paused = [dag for dag in dags if api.request("GET", "/" + dag)["is_paused"]]
    pools = json.loads((ROOT / "infrastructure/config/airflow/pools.json").read_text())
    stimuli = []
    try:
        for dag in paused:
            api.pause(dag, False)
        begin = (int(time.time()) // 60 + 2) * 60
        services = runtime_health(trial.project)
        for offset in (15, 915, 1815, 2715):
            time.sleep(max(0, begin + offset - time.time()))
            source = trial.source("recovery", len(stimuli) + 1)
            stimuli.append(dict(at=datetime.now(UTC).isoformat(), **source))
            if len(stimuli) == 2:
                api.run("ml_feature_build")
        time.sleep(max(0, begin + HOUR + 150 - time.time()))
        api.request("GET", "", params={"limit": 1})
        tasks = list(pool_usage.task_instances(api.client, include_retries=True))
        observations = list(pool_usage.observed_routes(api.client, tasks))
        result = measure(tasks, observations, pools, begin)
        windows = trial.query(
            "platform_control",
            """
            SELECT json_build_object('id',w.window_id,'dataset',w.dataset,'generation',w.generation,
                'closed',w.closed_at,'consumed',w.consumed_at,'reason',w.reason,'records',w.record_count,
                'offsets',w.offsets,'quarantined',o.quarantined_at IS NOT NULL)
            FROM control.stream_window w JOIN control.transport_outbox o USING(window_id)
            WHERE w.closed_at IS NOT NULL AND w.closed_at<=to_timestamp(:'finish'::bigint)
            ORDER BY w.closed_at,w.window_id;
            """,
            finish=begin + HOUR,
        )
        rounds = stream_rounds.summarize(
            [
                {
                    **row,
                    "closed": datetime.fromisoformat(row["closed"]),
                    "consumed": datetime.fromisoformat(row["consumed"])
                    if row["consumed"]
                    else None,
                }
                for row in map(json.loads, windows.splitlines())
            ],
            tasks,
            datetime.fromtimestamp(begin, UTC),
            datetime.fromtimestamp(begin + HOUR, UTC),
        )
        for row in rounds["windows"]:
            row["closed"] = row["closed"].isoformat()
            row["consumed"] = row["consumed"].isoformat() if row["consumed"] else None
        current = runtime_health(trial.project)
        if services != current or any(row["oom"] for row in current.values()):
            result["status"] = "FAILED"
        for stimulus in stimuli:
            source = {key: stimulus[key] for key in ("file", "sha256", "seed")}
            try:
                stimulus["capture"] = trial.capture(source)
            except (ValueError, TypeError):
                result["status"] = "FAILED"
        return dict(
            **result,
            stimuli=stimuli,
            tasks=tasks,
            sftp_observations=observations,
            streaming_rounds=rounds,
            services_before=services,
            services_after=current,
            host=resources(),
        )
    finally:
        if paused:
            drain_dags(api, paused, time.monotonic() + 480)


def main():
    from scripts.quality_trial import Trial

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("compose", "host"), required=True)
    args = parser.parse_args()
    project = os.getenv("COMPOSE_PROJECT_NAME", "")
    if (
        not re.fullmatch(r"edep-test-[a-f0-9]{16}", project)
        or os.getenv("DEMO_SCHEDULES") != "false"
    ):
        raise ValueError("El ensayo requiere un proyecto aislado con los calendarios de referencia")
    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=30) as client:
        proof = observe(Trial(args.mode, Airflow(client), 900))
    result = dict(project=project, mode=args.mode, **proof)
    print(record("sustained-trial", result).relative_to(ROOT))


if __name__ == "__main__":
    main()
