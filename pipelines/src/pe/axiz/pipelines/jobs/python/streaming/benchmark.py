"""Verificación del ensayo Kafka externo en P13. El worker nunca recibe el socket Docker."""

import hashlib
import json
import math
from uuid import UUID

ENGINES = {
    "spark_microbatch": "microbatch",
    "spark_rtm_stateless": "rtm",
    "flink_stateless": "flink",
    "flink_stateful": "flink_stateful",
    "spark_stateful_comparison": "spark_stateful",
}


def oracle():
    # Reconstruir el lote sin depender del orden de llegada ni de los operadores.
    sample = []
    for i in range(120):
        sample.append(
            dict(event_id=str(i), currency="PEN" if i % 8 else "USD", cents=500 + i * 139 % 100000)
        )
    return sample, hashlib.sha256(json.dumps(sample).encode()).hexdigest()


def verify(mode, report):
    from ..processing.plans import digest

    sample, sha = oracle()
    if mode not in ENGINES.values() or report["mode"] != mode or sha != report["sha256"]:
        raise ValueError("Motor o corpus divergente")
    if [t["phase"] for t in report["trials"]] != ["cold", "warm", "steady"]:
        raise ValueError("Rondas insuficientes")
    if mode == "rtm" and report["trials"][0]["first_before_commit"] is not True:
        raise ValueError("Sin emisión observada antes del checkpoint")
    for index, trial in enumerate(report["trials"]):
        if trial["unique"] != len(sample):
            raise ValueError("Cobertura incompleta")
        if mode.endswith("_stateful"):
            for currency in ("PEN", "USD"):
                values = [x["cents"] for x in sample if x["currency"] == currency]
                expected = dict(
                    run=str(index),
                    event_id=currency,
                    currency=currency,
                    start_ms=1767225600000 + 60000 * index,
                    count=len(values),
                    total=sum(values),
                )
                if trial["windows"] != 2 or trial["totals"][currency] != expected:
                    raise ValueError("Ventana distinta del oráculo")
        else:
            if (
                trial["physical"] < len(sample) + 6
                or trial["duplicates"] != trial["physical"] - len(sample)
                or trial["p99_ms"] is not None
                or not 0 <= trial["p50_ms"] <= trial["p95_ms"]
                or not math.isfinite(trial["p95_ms"])
                or not trial["unique_per_second"] > 0
            ):
                raise ValueError("Medición incompleta o inválida")
    return digest(report).hex()


def report(db, experiment):
    row = db.execute(
        """SELECT results FROM control.operation_report WHERE process='P13'
      AND run_id=%s""",
        ("comparison/" + str(UUID(experiment)),),
    ).fetchone()
    if not row or set(row[0]) != set(ENGINES.values()):
        raise ValueError("Faltan las cinco rutas del ensayo aislado")
    return row[0]


def save(db, experiment, data):
    from psycopg.types.json import Jsonb

    from ..processing.plans import digest

    if set(data) != set(ENGINES.values()):
        raise ValueError("Ensayo incompleto")
    for mode, item in data.items():
        verify(mode, item)
    with db.transaction():
        db.execute(
            """INSERT INTO control.operation_report(process,run_id,results) VALUES('P13',%s,%s)
            ON CONFLICT DO NOTHING""",
            ("comparison/" + str(UUID(experiment)), Jsonb(data)),
        )
        if digest(report(db, experiment)) != digest(data):
            raise ValueError("El identificador ya corresponde a otro ensayo")
