"""D-73. Separar identidad de cálculo y procedencia de transporte."""

import re
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

from ..processing.plans import digest

MODEL = "transaction_fraud_detection"
POLICY = "calibrated-absolute-v1"
EPSILON = Decimal("1e-9")


def moment(value):
    timestamp = datetime.fromisoformat(value)
    if timestamp.tzinfo is None:
        raise ValueError("Fecha sin zona")
    return timestamp.astimezone(UTC)


def validate(event, assigned=None):
    t0 = moment(event["occurred_at"])
    if (
        event["model_id"] != MODEL
        or event["inference_channel"] != "REALTIME"
        or t0 != moment(event["decision_at"])
        or event["revision"] != 1
    ):
        raise ValueError("Canal, versión o tiempo de decisión inválido")
    if event["decision"] == "PENDING_MODEL":
        if (
            assigned
            or event["reason_code"] != "NO_APPROVED_RELEASE"
            or any(event[k] is not None for k in ("score", "model_version", "artifact_sha256"))
        ):
            raise ValueError("Pendiente con artefacto o score")
        return digest([MODEL, event["transaction_id"], event["occurred_at"]]).hex()
    if not assigned:
        raise ValueError("Sin asignación aprobada")
    model = str(UUID(event["model_version"]))
    if (
        model != assigned["candidate"]
        or event["artifact_sha256"] != assigned["hash"]
        or event["feature_contract"] != assigned["contract"]
        or event["threshold_version"] != assigned["threshold_version"]
        or event["threshold"] != assigned["threshold"]
        or event["feature_snapshot_id"] != assigned["dataset"]
    ):
        raise ValueError("Firma incompatible con la generación")
    if event["decision"] == "NOT_EVALUABLE":
        if event.get("score") is not None or not event.get("reason_code"):
            raise ValueError("Motivo o score incompatible")
    else:
        if (
            not event["feature_snapshot_id"]
            or not re.fullmatch("[0-9a-f]{64}", event["feature_hash"])
            or event["reason_code"] != "APPROVED_MODEL"
            or moment(event["available_at"]) > t0
            or moment(event["feature_event_time"]) > t0
        ):
            raise ValueError("Referencia no disponible al decidir")
        value = event["score"]
        if (
            type(value) not in (int, float)
            or not 0 <= value <= 1
            or event["decision"] != ("REVIEW" if value >= assigned["threshold"] else "PASS")
        ):
            raise ValueError("Score o decisión fuera del contrato")
    return digest(
        [
            "v1",
            event["scenario_id"],
            "REALTIME",
            "transaction",
            event["transaction_id"],
            t0.isoformat(),
            MODEL,
            model,
            assigned["contract"],
        ]
    ).hex()


def signature(event):
    # La dispersión numérica se verifica en el índice acumulativo antes de materializar.
    # La primera publicación conserva el score observado y la procedencia del transporte.
    volatile = {"emitted_at", "generation", "score"}
    return digest({k: v for k, v in event.items() if k not in volatile}).hex()


def provenance(event):
    return digest(
        {
            k: event.get(k)
            for k in (
                "model_id",
                "model_version",
                "artifact_sha256",
                "feature_contract",
                "feature_snapshot_id",
                "feature_hash",
                "threshold_version",
                "threshold",
                "reason_code",
                "inference_channel",
                "available_at",
                "feature_event_time",
            )
        }
    )


def assignment(db, generation):
    row = db.execute(
        """SELECT c.candidate_id,encode(c.sha256,'hex'),c.manifest
        FROM control.flink_operation o JOIN ml_control.candidate c ON c.candidate_id::text=o.evidence->>'model_release'
        JOIN ml_control.activation a ON a.candidate_id=c.candidate_id AND a.model_id=c.model_id
        JOIN ml_control.approval p ON p.approval_id=a.approval_id
        JOIN ml_control.validation v ON v.validation_id=p.validation_id AND v.candidate_id=c.candidate_id
        WHERE o.job_key='fraud_risk_live' AND o.generation=%s AND o.finished_at IS NOT NULL
        AND c.model_id=%s AND v.decision='APPROVED' ORDER BY o.finished_at LIMIT 1""",
        (generation, MODEL),
    ).fetchone()
    if not row:
        return None
    key, sha, meta = row
    return dict(
        candidate=str(key),
        dataset=meta["dataset"],
        hash=sha,
        contract=meta["contract"]["version"],
        threshold=meta["threshold"],
        threshold_version=meta["policy"]["version"],
    )


def register(db, deliveries, rejected):
    with db.transaction(), db.cursor() as cursor:
        if rejected:
            cursor.executemany(
                """INSERT INTO ml_control.prediction_rejection
                (generation,topic,partition_id,kafka_offset,cause) VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                rejected,
            )
        if not deliveries:
            return set()
        cursor.executemany(
            """INSERT INTO ml_control.prediction_delivery
            (generation,topic,partition_id,kafka_offset,prediction_id,revision,candidate_id,
            decision_at,decision,score,provenance,policy)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
            deliveries,
        )
        return set(
            cursor.execute(
                """SELECT prediction_id,revision FROM ml_control.model_prediction_index
            WHERE channel='REALTIME' AND status='DISPUTED' AND prediction_id=ANY(%s)""",
                ([row[4] for row in deliveries],),
            ).fetchall()
        )
