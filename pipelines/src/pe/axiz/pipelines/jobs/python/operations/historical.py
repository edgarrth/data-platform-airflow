"""Vincula un reproceso a Bronze aprobado y acredita su publicación semántica."""

from contextlib import closing
from datetime import datetime, timedelta
from uuid import UUID

from ..processing.plans import PREVIOUS, collect_inputs, digest

DATASETS = {"merchants": "references", "authorizations": "authorizations"}


def preview(conn, conf):
    from .maintenance import plan

    if set(conf) - {"dataset", "mode", "start", "end", "request_id"}:
        raise ValueError("Solicitud histórica inválida")
    dataset = conf["dataset"]
    if dataset == "authorizations":
        result = plan(conn, conf)
    else:
        result = {"dry_run": True}
        if {"start", "end", "request_id"} & conf.keys():
            if not {"start", "end"} <= conf.keys():
                raise ValueError("Se requiere un intervalo histórico completo")
            start, end = (datetime.fromisoformat(conf[name]) for name in ("start", "end"))
            if (
                not start.tzinfo
                or not end.tzinfo
                or not timedelta(0) < end - start <= timedelta(days=31)
            ):
                raise ValueError("Rango inválido")
            if "request_id" in conf:
                approved = approval(conn, UUID(conf["request_id"]))
                if approved[:3] != (dataset, start, end):
                    raise ValueError("La solicitud diverge de su autorización")
    _, fingerprint = cut(conn)
    return {**result, "bronze_cut": fingerprint.hex()}


def cut(conn):
    cuts = {}
    for name in PREVIOUS:
        inputs = collect_inputs(conn, name, require_confirmed=True)
        if not inputs:
            raise ValueError("Falta un corte Bronze reconciliado")
        cuts[name] = {layer: inputs[layer] for layer in ("publications", "streams")}
    return cuts, digest(cuts)


def approval(conn, key):
    row = conn.execute(
        """SELECT a.dataset,a.interval_start,a.interval_end,a.previous_gold,a.bronze_cut,
                  a.merchant_window,r.run_id
           FROM control.historical_publication_approval a
           LEFT JOIN control.historical_publication_run r USING(request_id)
           WHERE a.request_id=%s""",
        (key,),
    ).fetchone()
    if not row:
        raise ValueError("Se requiere una autorización histórica")
    return row


def prepare(conn, warehouse, run, conf):
    if set(conf) != {"mode", "dataset", "start", "end", "request_id"} or (
        conf["dataset"] not in DATASETS or conf["mode"] != "publish"
    ):
        raise ValueError("Solicitud de publicación histórica inválida")

    key = str(UUID(conf["request_id"]))
    begin, end = (datetime.fromisoformat(conf[name]) for name in ("start", "end"))
    dataset, start, stop, previous, fingerprint, window, owner = approval(conn, key)
    if (dataset, begin, end) != (conf["dataset"], start, stop) or owner not in (None, run):
        raise ValueError("La solicitud diverge de su autorización")
    result = conn.execute(
        "SELECT results FROM control.operation_report WHERE process='P18' AND run_id=%s", (run,)
    ).fetchone()
    if result:
        if result[0].get("request_id") != key:
            raise ValueError("La ejecución ya pertenece a otra solicitud histórica")
        return dict(publish=False, result=result[0])

    active = warehouse.execute(
        """SELECT g.release_id::uuid,s.gold_release_id FROM ops.active_release g
           JOIN semantic.release_context s ON true WHERE g.dataset='payments'"""
    ).fetchone()
    if not active:
        raise ValueError("No hay una publicación anterior")
    if active[0] != previous:
        if owner != run or not belongs(conn, active[0], key):
            raise ValueError("La publicación Gold anterior ya cambió")
        if str(active[0]) == str(active[1]):
            return dict(publish=False, result=complete(conn, warehouse, run, key))
    elif str(active[0]) != str(active[1]):
        raise ValueError("La publicación Gold y semántica anterior ya cambió")
    if owner is None:
        with conn.transaction():
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            frozen, observed = cut(conn)
    else:
        frozen = frozen_inputs(conn, key)
        observed = digest(frozen)
    if fingerprint != observed:
        raise ValueError("El corte Bronze difiere del aprobado")
    inputs = frozen[DATASETS[dataset]]
    if owner is None:
        from psycopg.types.json import Jsonb

        conn.execute(
            """INSERT INTO control.historical_publication_run(request_id,run_id,inputs)
               VALUES (%s,%s,%s) ON CONFLICT DO NOTHING""",
            (key, run, Jsonb(frozen)),
        )
        if approval(conn, key)[-1] != run:
            raise ValueError("La solicitud histórica fue reclamada por otra ejecución")

    if dataset == "merchants":
        refs = {ref["window_id"]: ref for ref in inputs["streams"]["merchants"]}
        historical = conn.execute(
            """SELECT p.inputs->'streams'->'merchants'
               FROM control.gold_candidate g JOIN control.silver_plan p
               ON p.plan_id=(g.silver->'references'->>'plan')::uuid WHERE g.release_id=%s""",
            (previous,),
        ).fetchone()
        if (
            str(window) not in refs
            or not historical
            or any(ref["window_id"] == str(window) for ref in historical[0])
            or not conn.execute(
                """SELECT 1 FROM control.stream_window w JOIN control.cdc_validation c USING(window_id)
                   WHERE w.window_id=%s AND (c.comparison='MATCH' OR c.snapshot_records=0)
                     AND c.emitted_at IS NOT NULL AND c.accepted+c.duplicates=w.record_count
                     AND w.closed_at IS NOT NULL""",
                (window,),
            ).fetchone()
        ):
            raise ValueError("Falta una ventana de corrección de comercios reconciliada y nueva")
        from ...spark.sources import changes
        from ..ingestion.connections import storage
        from ..processing.conformance import utc

        with closing(storage()) as objects:
            rows = changes(
                conn, objects, {"streams": {"merchants": [refs[str(window)]]}}, "merchants"
            )
            if not any(
                row["source_version"] > 1
                and row.get("effective_at")
                and start <= utc(row["effective_at"], row) < stop
                for row in rows
            ):
                raise ValueError(
                    "La ventana CDC no contiene una corrección con vigencia en el intervalo"
                )
    else:
        from .maintenance import plan, replay

        request = plan(conn, {**conf, "mode": "replay"})
        batches = replay(conn, run, request, process="P18_BRONZE")["batches"]
        admitted = {ref["batch"] for ref in inputs["publications"]["authorizations"]}
        if not set(batches) <= admitted:
            raise ValueError("El corte no contiene todos los lotes históricos autorizados")

    return dict(publish=True, request_id=key)


def frozen_inputs(conn, key):
    row = conn.execute(
        "SELECT inputs FROM control.historical_publication_run WHERE request_id=%s", (key,)
    ).fetchone()
    if not row:
        raise ValueError("Publicación histórica no iniciada")
    return row[0]


def bind(conn, dataset, request, inputs):
    key = str(UUID(request))
    _, _, _, _, fingerprint, _, run = approval(conn, key)
    frozen = frozen_inputs(conn, key)
    if not run or digest(frozen) != fingerprint:
        raise ValueError("Publicación histórica no iniciada o corte sustituido")
    for parent in PREVIOUS[dataset]:
        row = conn.execute(
            """SELECT p.inputs->>'historical_request',c.snapshots
               FROM control.silver_plan p JOIN control.silver_commit c USING(plan_id)
               WHERE dataset=%s ORDER BY revision DESC LIMIT 1""",
            (parent,),
        ).fetchone()
        if (
            not row
            or row[0] != key
            or any(inputs["snapshots"].get(k) != v for k, v in row[1].items())
        ):
            raise ValueError("La revisión Silver no consume el corte histórico aprobado")
    return {**inputs, **frozen[dataset], "historical_request": key}


def protect_merchant_history(db, target, inputs, merchants):
    from ..processing.conformance import Rejection, utc

    active = target.execute(
        "SELECT release_id FROM ops.active_release WHERE dataset='payments'"
    ).fetchone()
    if not active:
        return
    previous = db.execute(
        """SELECT p.inputs->'streams'->'merchants' FROM control.gold_candidate g
           JOIN control.silver_plan p ON p.plan_id=(g.silver->'references'->>'plan')::uuid
           WHERE g.release_id=%s""",
        active,
    ).fetchone()
    if not previous:
        raise ValueError("La release vigente carece de un corte histórico de comercios")
    admitted = {row["window_id"] for row in previous[0]}
    changes = [
        row for row in merchants if row["source_version"] > 1 and row["_window"] not in admitted
    ]
    if not changes:
        return
    coverage = dict(
        target.execute(
            """SELECT payload->>'merchant_id',max((payload->>'occurred_at')::timestamptz)
           FROM gold_store.projection WHERE release_id=%s AND dataset='fct_payments'
           AND payload->>'merchant_id'=ANY(%s::text[]) GROUP BY 1""",
            (active[0], sorted({row["merchant_id"] for row in changes})),
        ).fetchall()
    )
    request = inputs.get("historical_request")
    auth = approval(db, request) if request else None
    for row in changes:
        boundary = coverage.get(row["merchant_id"])
        effective = utc(row.get("effective_at") or row["updated_at"], row)
        if (
            boundary
            and effective <= boundary
            and not (
                auth
                and auth[0] == "merchants"
                and auth[1] <= effective < auth[2]
                and str(auth[5]) == row["_window"]
            )
        ):
            raise Rejection("HISTORICAL_MERCHANT_APPROVAL_REQUIRED", row)


def belongs(conn, gold, key):
    return requests_for_gold(conn, gold) == dict.fromkeys(PREVIOUS, key)


def requests_for_gold(conn, gold):
    rows = conn.execute(
        """SELECT p.dataset,p.inputs->>'historical_request'
           FROM control.gold_candidate g CROSS JOIN LATERAL jsonb_each(g.silver) source
           JOIN control.silver_plan p ON p.plan_id=(source.value->>'plan')::uuid
           JOIN control.silver_commit c USING(plan_id)
           WHERE g.release_id=%s AND g.built_at IS NOT NULL""",
        (gold,),
    ).fetchall()
    return dict(rows)


def verify_activation(conn, warehouse, gold):
    requests = requests_for_gold(conn, gold)
    pending = {
        key
        for key in requests.values()
        if key is not None
        and not conn.execute(
            """SELECT 1 FROM control.historical_publication_run r
               JOIN control.operation_report o ON o.process='P18' AND o.run_id=r.run_id
               WHERE r.request_id=%s AND o.results->>'request_id'=%s""",
            (key, key),
        ).fetchone()
    }
    if not pending:
        return
    if len(pending) != 1:
        raise ValueError("El candidato mezcla cortes históricos independientes")
    (key,) = pending
    if requests != dict.fromkeys(PREVIOUS, key):
        raise ValueError("El candidato mezcla cortes históricos independientes")
    _, _, _, previous, _, _, owner = approval(conn, key)
    current = warehouse.execute(
        "SELECT release_id::uuid FROM ops.active_release WHERE dataset='payments'"
    ).fetchone()
    if not owner or not current or current[0] not in (previous, UUID(str(gold))):
        raise ValueError("La activación histórica requiere la versión Gold anterior autorizada")


def complete(conn, warehouse, run, key):
    from .reports import record

    _, _, _, previous, _, _, owner = approval(conn, key)
    active = warehouse.execute(
        """SELECT g.release_id::uuid,s.semantic_release_id FROM ops.active_release g
           JOIN semantic.release_context s ON s.gold_release_id=g.release_id::uuid
           WHERE g.dataset='payments'"""
    ).fetchone()
    if owner != run or not active or active[0] == previous:
        raise ValueError("No se activó la nueva publicación histórica")
    if not belongs(conn, active[0], key):
        raise ValueError("La publicación activa no corresponde a todas las revisiones autorizadas")
    return record(
        conn,
        "P18",
        run,
        dict(
            mode="publish",
            request_id=key,
            previous_gold=str(previous),
            gold=str(active[0]),
            semantic=active[1],
            datasets=sorted(PREVIOUS),
        ),
    )
