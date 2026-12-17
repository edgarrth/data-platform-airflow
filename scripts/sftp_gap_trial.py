"""Comprueba la recuperación de P30 tras dos huecos reales de observación."""

import argparse
import json
import time
from datetime import datetime
from uuid import uuid4

import httpx
from pe.axiz.data_engineering.ingestion.sftp import Policy

from scripts.coordinated_backup import drain_dags
from scripts.demo import Airflow
from scripts.evidence import ROOT, record
from scripts.native_backfill import sql
from scripts.quality_trial import Trial

DISCOVERY = "sftp_arrival_discovery"
CONSUMER = "settlements_ingestion"
SILVER = "settlements_silver"


def current(project, name):
    rows = sql(
        project,
        """
        SELECT json_build_object('candidate',candidate_id,'generation',observation_generation,
             'status',status,'first',first_seen_at,'last',last_observed_at,'size',size_bytes,
             'count',stable_observation_count,'gap',observation_gap,'extra',awaiting_extra)
        FROM control.sftp_observation
        WHERE source_id='sftp_settlements' AND remote_path=:'path' AND current_generation;
        """,
        path="/inbound/" + name,
    )
    return rows[0] if rows else None


def after_gap(previous, policy):
    limit = datetime.fromisoformat(previous["last"]).timestamp() + policy.max_gap + 3
    while time.time() < limit:
        time.sleep(min(10, max(0, limit - time.time())))


def witness(trial, name, previous, policy, *, drain):
    trial.api.pause(DISCOVERY, False)
    deadline = time.monotonic() + policy.max_gap + 120
    while time.monotonic() < deadline:
        row = current(trial.project, name)
        if row and (previous is None or row["last"] != previous["last"]):
            if not drain:
                return row
            drain_dags(trial.api, [DISCOVERY], time.monotonic() + 90)
            confirmed = current(trial.project, name)
            if confirmed != row:
                raise ValueError("P30 avanzó durante el drenaje del ensayo")
            return row
        time.sleep(3)
    raise TimeoutError("P30 no confirmó una observación nueva")


def observe(trial):
    api = trial.api
    worker = json.loads(trial.command("config", "--format", "json"))["services"]["airflow-worker"]
    policy = Policy.from_settings(worker["environment"])
    paused = {
        dag: api.request("GET", "/" + dag)["is_paused"] for dag in (DISCOVERY, CONSUMER, SILVER)
    }
    try:
        drain_dags(api, [DISCOVERY, CONSUMER, SILVER], time.monotonic() + 300)
        token = uuid4().hex[:16]
        trial.source("late_begin", token)
        source = trial.source("late_finish", token)
        name = source["file"]
        initial = witness(trial, name, None, policy, drain=True)
        after_gap(initial, policy)
        resumed = witness(trial, name, initial, policy, drain=True)
        after_gap(resumed, policy)
        extra = witness(trial, name, resumed, policy, drain=False)
        if (
            len({row["candidate"] for row in (initial, resumed, extra)}) != 1
            or len({row["generation"] for row in (initial, resumed, extra)}) != 1
            or len({row["first"] for row in (initial, resumed, extra)}) != 1
            or len({row["size"] for row in (initial, resumed, extra)}) != 1
            or [row["count"] for row in (initial, resumed, extra)] != [1, 1, 2]
            or [row["extra"] for row in (initial, resumed, extra)] != [False, True, False]
            or not resumed["gap"]
            or not extra["gap"]
        ):
            raise ValueError("El hueco alteró el historial o sumó una observación prematura")
        api.pause(CONSUMER, False)
        deadline = time.monotonic() + (policy.observations + 2) * policy.poll + 300
        while time.monotonic() < deadline:
            final = current(trial.project, name)
            if final is not None and final["status"] == "RAW_COMMITTED":
                return dict(
                    status="PASS",
                    project=trial.project,
                    sha256=source["sha256"],
                    batch=trial.capture(source),
                    initial=initial,
                    resumed=resumed,
                    extra=extra,
                    final=final,
                    max_gap_seconds=policy.max_gap,
                )
            time.sleep(5)
        raise TimeoutError("P01 no confirmó la captura después de recuperar P30")
    finally:
        for dag, state in paused.items():
            api.pause(dag, state)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("compose", "host"), required=True)
    args = parser.parse_args()
    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20) as client:
        result = observe(Trial(args.mode, Airflow(client), 1200))
    print(record("sftp-gap-trial", dict(mode=args.mode, **result)).relative_to(ROOT))


if __name__ == "__main__":
    main()
