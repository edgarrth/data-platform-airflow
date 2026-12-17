"""Comprobar la entrega de la semilla a Silver por P31 y C02 sin adelantar cierres."""

import json
import subprocess
import time
from collections import defaultdict
from datetime import datetime

from scripts.evidence import ROOT
from scripts.status import COMPOSE

QUERY = """
BEGIN READ ONLY;
SELECT json_build_object(
    'window',w.window_id,'dataset',w.dataset,'generation',w.generation,
    'rows',w.record_count,'reason',w.reason,'closed',w.closed_at,
    'delivered',o.dispatched_at,'quarantined',o.quarantined_at IS NOT NULL,
    'validated',c.accepted+c.duplicates,'comparison',c.comparison,'emitted',c.emitted_at,
    'confirmation_run',c.run_id)
FROM control.stream_window w
LEFT JOIN control.transport_outbox o USING(window_id)
LEFT JOIN control.cdc_validation c USING(window_id)
WHERE w.dataset='payments.events.v1' OR w.dataset LIKE 'cdc.%'
ORDER BY w.opened_at,w.window_id;
ROLLBACK;
"""


def inspect():
    result = subprocess.check_output(
        [
            *COMPOSE,
            "exec",
            "-T",
            "postgres-platform",
            "psql",
            "-U",
            "ingest",
            "-d",
            "platform_control",
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            QUERY,
        ],
        timeout=30,
        text=True,
    )
    return [json.loads(line) for line in result.splitlines()]


def pending(rows, seed):
    targets = {
        "payments.events.v1": seed["payments"],
        "cdc.pg.source.payments.authorizations": seed["authorizations"],
        "cdc.pg.source.payments.customers": seed["customers"],
        "cdc.pg.source.payments.merchants": seed["merchants"],
        "cdc.mongo.source_disputes.disputes": seed["disputes"],
        "cdc.mongo.source_disputes.investigations": 1,
    }
    if min(targets.values()) <= 0:
        raise ValueError("La semilla debe cubrir todas las fuentes")
    totals = defaultdict(int)
    identities = set()
    generations = set()
    missing = set()
    for row in rows:
        topic = row["dataset"]
        if topic not in targets:
            continue
        if row["window"] in identities or row["quarantined"]:
            raise ValueError("Ventana repetida o en cuarentena")
        identities.add(row["window"])
        generations.add(row["generation"])
        if not row["closed"] or not row["delivered"]:
            missing.add(topic)
            continue
        if topic.startswith("cdc."):
            if not row["emitted"]:
                missing.add(topic)
                continue
            if (
                row["validated"] != row["rows"]
                or row["comparison"] != "MATCH"
                or not row["confirmation_run"]
            ):
                raise ValueError("Reconciliación de la semilla incompleta en " + topic)
        totals[topic] += row["rows"]
    if len(generations) > 1:
        raise ValueError("Generaciones mezcladas en la semilla")
    return missing | {k for k, v in targets.items() if totals[k] < v}


def wait(api, dags, since, deadline):
    seed = json.loads((ROOT / "artifacts/reports/startup/ready.json").read_text())["seed"]
    while True:
        rows = inspect()
        remaining = pending(rows, seed)
        if not remaining:
            return rows
        if time.monotonic() >= deadline:
            raise TimeoutError("Ventanas iniciales pendientes en " + ", ".join(sorted(remaining)))
        for dag in dags:
            for row in api.runs(dag):
                if (
                    row["state"] == "failed"
                    and row["start_date"]
                    and datetime.fromisoformat(row["start_date"]) >= since
                ):
                    raise RuntimeError(f"Falló {dag} en {row['dag_run_id']}")
        time.sleep(8)
