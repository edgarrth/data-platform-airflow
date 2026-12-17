"""Filtro importable desde el triggerer. Nunca deserializa eventos financieros."""

import json
from uuid import UUID

ROUTES = {
    "payments.events.v1": "payments",
    "payments.replay.v1": "payments_replay",
    "authorizations.events.v1": "authorization_events",
    "risk.predictions.v1": "risk_predictions",
    "risk.alerts.v1": "risk_alerts",
    "risk.kpis.provisional.v1": "risk_kpis_provisional",
    "risk.correlations.v1": "risk_correlations",
    "risk.velocity.v1": "risk_velocity",
    **{
        f"cdc.pg.source.payments.{name}": name
        for name in ("authorizations", "customers", "merchants")
    },
    **{f"cdc.mongo.source_disputes.{name}": name for name in ("disputes", "investigations")},
}

STREAM_PARTITIONS = {topic: 1 if topic == "risk.kpis.provisional.v1" else 3 for topic in ROUTES}


def asset(topic):
    name = ROUTES[topic]
    return (
        f"bronze.cdc.{name}.raw_committed" if topic.startswith("cdc.") else f"bronze.{name}.ready"
    )


def accept(message):
    raw = message.value()
    if message.topic() != "data.pipeline.events.v1" or not raw or len(raw) > 2048:
        return None
    try:
        event = json.loads(raw)
        if not isinstance(event, dict) or event["dataset"] not in ROUTES:
            return None
        expected = (
            "bronze_cdc_committed"
            if event["dataset"].startswith("cdc.")
            else "bronze_risk_committed"
            if event["dataset"].startswith("risk.")
            else "bronze_payments_committed"
        )
        if event["type"] != expected or event["schema_version"] != 1:
            return None
        return {
            "window_id": str(UUID(event["window_id"])),
            "generation": str(UUID(event["generation"])),
            "dataset": event["dataset"],
        }
    except (ValueError, TypeError, AttributeError, KeyError, RecursionError):
        return None


MAX_BYTES = 64 * 2**20


def fragments(records, limit=MAX_BYTES):
    """Cuenta UTF-8 y el salto de línea final y nunca separa un registro."""
    chunk = []
    size = 0
    for record in records:
        length = len(record.encode()) + 1
        if length > limit:
            raise ValueError("Un registro supera el límite individual de Bronze")
        if chunk and size + length > limit:
            yield chunk
            chunk = []
            size = 0
        chunk.append(record)
        size += length
    if chunk:
        yield chunk
