"""Contrato de resultados Flink. Las predicciones tienen un único escritor M07."""

import base64
import json
from datetime import datetime
from decimal import Decimal

from ..processing.plans import digest
from .dispatch import records

TOPICS = {
    "risk.velocity.v1": ("risk_velocity", "signal_id", "fraud_risk_live"),
    "risk.correlations.v1": ("risk_correlations", "correlation_id", "payment_correlation_live"),
    "risk.kpis.provisional.v1": (
        "risk_kpis_provisional",
        "metric_window_key",
        "payment_correlation_live",
    ),
    "risk.alerts.v1": ("risk_alerts", "signal_id", "fraud_risk_live"),
    "risk.predictions.v1": ("risk_predictions", "prediction_id", "fraud_risk_live"),
}


def owner(topic):
    if topic not in TOPICS:
        raise ValueError("Canal de riesgo desconocido")
    return "M07" if topic == "risk.predictions.v1" else "F02"


def pending(db, process):
    return [
        str(key)
        for key, topic in db.execute("""SELECT w.window_id,w.dataset FROM control.stream_window w
       JOIN control.transport_outbox o USING(window_id) LEFT JOIN control.risk_publication r USING(window_id)
       WHERE w.closed_at IS NOT NULL AND o.dispatched_at IS NOT NULL AND o.quarantined_at IS NULL AND r.emitted_at IS NULL
       AND w.dataset LIKE 'risk.%%' ORDER BY w.closed_at,w.window_id""")
        if owner(topic) == process
    ][:12]


def validate(event, topic):
    name, field, job = TOPICS[topic]
    if (
        event["output_topic"] != topic
        or event["schema_version"] != 1
        or event["job"] != job
        or event["processing_engine"] != "FLINK"
        or event["processing_mode"] != "REALTIME"
        or not event["event_id"]
        or event["currency"] not in ("PEN", "USD")
        or type(event["revision"]) is not int
        or event["revision"] < 1
        or type(event["generation"]) is not int
        or event["generation"] < 1
        or datetime.fromisoformat(event["occurred_at"]).tzinfo is None
    ):
        raise ValueError("Envelope de riesgo inválido")
    if name == "risk_velocity":
        expected = digest(["velocity", event["event_id"]]).hex()
        if event["count"] < 1 or event["window_seconds"] != 300:
            raise ValueError("Ventana de velocidad inválida")
    elif name == "risk_correlations":
        expected = digest(["pair", event["authorization_id"]]).hex()
        if event["status"] not in {
            "WAITING",
            "TIMEOUT",
            "INACTIVE",
            "MATCHED",
            "LATE_MATCH",
            "NOT_EVALUABLE",
            "REVERSED",
            "CONFLICT",
        }:
            raise ValueError("Estado de correlación desconocido")
    elif name == "risk_kpis_provisional":
        start = int(datetime.fromisoformat(event["occurred_at"]).timestamp() * 1000) // 300000
        expected = digest([event["merchant_id"], event["currency"], start]).hex()
        if (
            event["status"] not in ("PROVISIONAL", "CORRECTED", "FINAL")
            or event["count"] < 1
            or not Decimal(event["amount"]).is_finite()
        ):
            raise ValueError("Métrica inválida")
    elif name == "risk_predictions":
        expected = digest(
            ["transaction_fraud_detection", event["transaction_id"], event["occurred_at"]]
        ).hex()
        if (
            event["decision"] != "PENDING_MODEL"
            or any(event[k] is not None for k in ("score", "model_version", "artifact_sha256"))
            or event["reason_code"] != "NO_APPROVED_RELEASE"
        ):
            raise ValueError("Predicción sin una release aprobada verificable")
    else:
        expected = digest(["alert", event["event_id"]]).hex()
    if event[field] != expected:
        raise ValueError("Identificador de salida incompatible")
    return expected


def decode(db, s3, item):
    topic = item["dataset"]
    seen = {}
    for record in records(db, s3, item):
        event = json.loads(base64.b64decode(record["value"], validate=True))
        key = validate(event, topic)
        signature = digest({k: v for k, v in event.items() if k != "emitted_at"}).hex()
        index = (key, event["revision"])
        if index in seen:
            if seen[index] != signature:
                raise ValueError("Revisión contradictoria")
            continue
        seen[index] = signature
        yield (
            key,
            event["revision"],
            signature,
            event["event_id"],
            event["transaction_id"],
            event["authorization_id"],
            event["merchant_id"],
            event["currency"],
            event["occurred_at"],
            event["emitted_at"],
            event.get("status", event.get("decision", "OBSERVED")),
            event.get("count"),
            Decimal(event["amount"]) if event.get("amount") else None,
            event.get("score"),
            event.get("model_id"),
            event.get("model_version"),
            event["job"],
            event["generation"],
            topic,
            record["partition"],
            record["offset"],
            item["window_id"],
        )
