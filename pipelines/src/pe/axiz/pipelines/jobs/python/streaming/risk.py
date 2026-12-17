"""Contrato de resultados Flink. Las predicciones tienen un único escritor M07."""

import base64
import json
from datetime import datetime
from decimal import Decimal

from ..processing.plans import digest
from . import predictions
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


def validate(event, topic, assigned=None):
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
        expected = predictions.validate(event, assigned)
    else:
        expected = digest(["alert", event["event_id"]]).hex()
    if event[field] != expected:
        raise ValueError("Identificador de salida incompatible")
    return expected


def decode(db, s3, item):
    topic = item["dataset"]
    seen = {}
    scoring = topic == "risk.predictions.v1"
    releases = {}
    accepted = []
    rejected = []
    observations = []
    for record in records(db, s3, item):
        position = (item["generation"], topic, record["partition"], record["offset"])
        try:
            event = json.loads(base64.b64decode(record["value"], validate=True))
            if scoring:
                generation = event["generation"]
                if type(generation) is not int or not 0 < generation < 2**63:
                    raise ValueError("Generación no válida")
                if generation not in releases:
                    releases[generation] = predictions.assignment(db, generation)
            key = validate(event, topic, releases[generation] if scoring else None)
            signature = digest({k: v for k, v in event.items() if k != "emitted_at"}).hex()
            if scoring:
                if event["model_version"] is not None:
                    signature = predictions.signature(event)
                provenance = predictions.provenance(event)
                reference = (
                    predictions.observation(position, event, provenance)
                    if event["model_version"] is not None
                    else None
                )
                accepted.append(
                    (
                        *position,
                        key,
                        event["revision"],
                        event["model_version"],
                        predictions.moment(event["decision_at"]),
                        event["decision"],
                        Decimal(str(event["score"])) if event["score"] is not None else None,
                        provenance,
                        predictions.POLICY,
                    )
                )
                if reference:
                    observations.append(reference)
        except (ValueError, KeyError, TypeError, OverflowError):
            if not scoring:
                raise
            rejected.append((*position, "INVALID_PREDICTION"))
            continue
        index = (key, event["revision"])
        previous = seen.get(index)
        if previous:
            if not scoring and previous[0] != signature:
                raise ValueError("Revisión contradictoria")
            if (
                record["partition"] != previous[2]["partition"]
                or record["offset"] >= previous[2]["offset"]
            ):
                continue
        seen[index] = (signature, event, record)
    disputed = predictions.register(db, accepted, rejected, observations) if scoring else set()
    for (key, revision), (signature, event, record) in seen.items():
        if (key, revision) in disputed:
            continue
        extra = (
            (event["artifact_sha256"], event.get("feature_snapshot_id"), event.get("threshold"))
            if scoring
            else ()
        )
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
            *extra,
        )
