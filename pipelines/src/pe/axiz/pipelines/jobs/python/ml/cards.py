"""Fichas M10 sin datos individuales ni rutas privadas de los artefactos."""

from ..processing.plans import digest

HEADER = "Modelo de laboratorio sobre población sintética. Sin decisiones de crédito o bloqueo. Revisar evaluación y versión en Grafana."
MARKER = "\n\n## Fichas de versiones EDEP\n"


def render(db, name):
    docs = [HEADER + MARKER]
    for key, dataset, sha, meta, decision, metrics, generation in db.execute(
        """SELECT c.candidate_id,c.dataset_id,encode(c.sha256,'hex'),c.manifest,
           v.decision,v.metrics,a.generation FROM ml_control.candidate c
           LEFT JOIN ml_control.validation v ON v.candidate_id=c.candidate_id
                AND v.policy_version=c.manifest->'policy'->>'version'
           LEFT JOIN ml_control.active a ON a.candidate_id=c.candidate_id
           WHERE c.model_id=%s ORDER BY c.trained_at,c.candidate_id""",
        (name,),
    ):
        contract = meta["contract"]
        model = contract["models"][name]
        metrics = metrics or {}
        summary = ", ".join(
            f"{measure}={metrics[measure]:.5f}"
            for measure in ("auc", "ap", "recall", "fpr", "brier", "tpr_gap")
            if metrics.get(measure) is not None
        )
        docs.extend(
            [
                f"### {key}",
                f"Estado de M05 {decision or 'PENDING'}. Generación activa {generation or 'ninguna'}.",
                f"{model['outcome']}. Horizonte de {model['horizon_days']} días. {contract['population']}.",
                f"Se excluyen {', '.join(contract['exclusions'])}. Variables {', '.join(contract['features'])}.",
                f"Dataset {dataset}. Entrenamiento hasta {meta['train_end']}. Calibración hasta {meta['calibration_end']}.",
                f"Política {meta['policy']['version']}. Umbral {meta['threshold']}. {summary}",
                f"SHA-256 {sha}.",
            ]
        )
    events = []
    for event, payload, status, revision, parent, result in db.execute(
        """SELECT o.event_id,o.payload,o.status,e.revision,e.previous_revision,e.result
         FROM control.metadata_outbox o
         LEFT JOIN ml_control.evaluation e ON e.candidate_id::text=o.payload->>'candidate_id'
          AND e.process=o.payload->>'process' AND e.as_of=(o.payload->>'as_of')::timestamptz
          AND e.model_id=o.entity_key AND e.revision=coalesce((o.payload->>'evaluation_revision')::bigint,1)
         WHERE o.event_type='ML_EVALUATION' AND o.entity_key=%s ORDER BY e.as_of,e.process,e.candidate_id,e.revision,o.event_id""",
        (name,),
    ):
        if (
            not result
            or digest(result).hex() != payload["result_sha256"]
            or result["state"] != payload["state"]
            or parent != payload.get("previous_evaluation_revision")
        ):
            raise ValueError("Evento de seguimiento sin respaldo")
        docs.append(
            f"- {payload['as_of']} {payload['process']} {payload['candidate_id']} "
            f"revisión {revision}, {payload['state']} ({payload['result_sha256']})"
        )
        if status == "PENDING":
            events.append(event)
    return "\n\n".join(docs), events


def publish(catalog, model, owner, description):
    old = model.get("description", "")
    if old != HEADER and not old.startswith(HEADER + MARKER):
        raise ValueError("Revisar descripción manual del modelo")
    owners = {o["name"] for o in model.get("owners", [])}
    if owners and owners != {owner}:
        raise ValueError("Revisar responsable del modelo")
    changes = []
    if not owners:
        changes.append(
            dict(
                op="add",
                path="/owners",
                value=[dict(type="team", id=catalog.entity("teams", owner)["id"])],
            )
        )
    if old != description:
        changes.append(dict(op="replace", path="/description", value=description))
    if changes:
        catalog.patch(
            "mlmodels",
            model["id"],
            [dict(op="test", path="/description", value=old), *changes],
        )
    actual = catalog.entity("mlmodels", model["fullyQualifiedName"], fields="owners")
    if (
        actual["id"] != model["id"]
        or actual["description"] != description
        or {(o["type"], o["name"]) for o in actual["owners"]} != {("team", owner)}
    ):
        raise ValueError("Ficha o responsable ML divergente")
