"""Replay con estado y watermark. No comparte salidas, checkpoints ni offsets con Bronze."""

import json
from collections import defaultdict
from datetime import UTC, datetime

from ..python.processing.conformance import currency, money, utc
from ..python.processing.plans import digest

SCHEMA = "event_id STRING, event_time TIMESTAMP, currency STRING, cents BIGINT"


def normalize(row):
    if not row.get("event_id"):
        raise ValueError("Evento sin identidad")
    return dict(
        event_id=row["event_id"],
        event_time=utc(row["event_time"], row).isoformat(),
        currency=currency(row),
        cents=int(money(row["amount"], row) * 100),
    )


def oracle(events):
    unique = {}
    by_minute = defaultdict(lambda: [0, 0])
    for row in events:
        identity = row["event_id"]
        if identity in unique:
            if row != unique[identity]:
                raise ValueError("Colisión de evento en replay")
            continue
        unique[identity] = row
        stamp = int(datetime.fromisoformat(row["event_time"]).astimezone(UTC).timestamp())
        key = f"{stamp - stamp % 60}:{row['currency']}"
        by_minute[key][0] += 1
        by_minute[key][1] += row["cents"]
    if not unique:
        raise ValueError("Replay sin eventos")
    return dict(by_minute)


def execute(spark, root, events):
    # Un corte acotado en un único lote de datos. Se permite el lote de avance del watermark.
    expected = oracle(events)
    stream = spark.readStream.schema(SCHEMA).option("mode", "FAILFAST").json(root + "/state-input")
    state = stream.withWatermark("event_time", "20 seconds").dropDuplicatesWithinWatermark(
        ["event_id"]
    )
    target = root + "/deduplicated"
    query = (
        state.writeStream.format("parquet")
        .option("path", target)
        .option("checkpointLocation", root + "/state-checkpoint")
        .trigger(availableNow=True)
        .start()
    )
    try:
        if not query.awaitTermination(420):
            raise TimeoutError("Replay con estado inconcluso")
        progress = [json.loads(row.json) for row in query.recentProgress]
    finally:
        if query.isActive:
            query.stop()
    output = spark.read.parquet(target)
    rows = (
        output.selectExpr(
            "CAST(window(event_time,'1 minute').start AS long) AS minute", "currency", "cents"
        )
        .groupBy("minute", "currency")
        .agg({"cents": "sum", "*": "count"})
    )
    actual = {
        f"{row.minute}:{row.currency}": [row["count(1)"], row["sum(cents)"]]
        for row in rows.collect()
    }
    if expected != actual:
        raise ValueError("El estado no coincide con el oráculo de ventanas")
    operators = [state for p in progress for state in p["stateOperators"]]
    if not operators or sum(x["numInputRows"] for x in progress) != len(events):
        raise ValueError("Falta evidencia del estado o de la lectura completa")
    return dict(
        query_id=str(query.id),
        windows=len(actual),
        checksum=digest(actual).hex(),
        raw=len(events),
        unique=sum(v[0] for v in actual.values()),
        max_state_bytes=max(op["memoryUsedBytes"] for op in operators),
        watermark=progress[-1]["eventTime"].get("watermark"),
        dropped_by_watermark=sum(op["numRowsDroppedByWatermark"] for op in operators),
        checkpoint_ms=sum(p["durationMs"].get("commitOffsets", 0) for p in progress),
    )
