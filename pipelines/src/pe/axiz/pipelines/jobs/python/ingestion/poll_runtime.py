"""Ejecución en el worker. En backfill sólo se resuelven objetos autorizados."""

import json
from contextlib import ExitStack, closing
from datetime import UTC, datetime

import psycopg

from . import polling as poll
from .bronze import committed
from .connections import db, storage


def resolve(dataset, mode, ctx):
    interval = {
        key: ctx.get("data_interval_" + key).astimezone(UTC).isoformat()
        if ctx.get("data_interval_" + key)
        else None
        for key in ("start", "end")
    }
    if interval["start"] == interval["end"]:
        interval = {"start": None, "end": None}
    run = ctx["dag_run"]
    kind = getattr(run.run_type, "value", run.run_type)
    if kind == "backfill":
        if dataset != poll.AUTH or not all(interval.values()) or not run.conf.get("request_id"):
            raise ValueError("El backfill requiere solicitud aprobada e intervalo")
        return {"historical": True, "request_id": str(run.conf["request_id"]), **interval}
    if dataset == poll.DOCS:
        mode = ctx["params"]["load_mode"]
        if kind == "scheduled" and ctx["data_interval_end"].in_timezone("America/Lima").hour == 3:
            mode = "snapshot"
    with ExitStack() as stack:
        source = connect(stack, dataset)
        upper = (
            source.execute("SELECT clock_timestamp()").fetchone()[0]
            if dataset == poll.AUTH
            else source.admin.command("hello")["localTime"].replace(tzinfo=UTC)
        )
        return poll.claim(
            stack.enter_context(db()), dataset, mode, ctx["run_id"], upper, **interval
        )


def connect(stack, dataset):
    from airflow.sdk import Connection

    config = Connection.get(poll.SOURCES[dataset])
    if dataset == poll.AUTH:
        return stack.enter_context(
            psycopg.connect(
                host=config.host,
                port=config.port,
                user=config.login,
                password=config.password,
                dbname=config.schema,
                connect_timeout=8,
                options="-c statement_timeout=90000",
            )
        )
    from pymongo import MongoClient

    return stack.enter_context(
        MongoClient(
            config.host,
            config.port,
            username=config.login,
            password=config.password,
            authSource=config.schema,
            directConnection=True,
            serverSelectionTimeoutMS=10000,
            socketTimeoutMS=30000,
        )
    )


def execute(operation, window, ref=None):
    with ExitStack() as stack:
        conn = stack.enter_context(db())
        if operation == "confirm":
            receipt = committed(conn, window)
            if receipt != ref:
                raise ValueError("El recibo de commit no coincide")
            return receipt
        if window["committed"]:
            return committed(conn, window) if operation == "publish" else {}
        s3 = stack.enter_context(closing(storage()))
        if operation == "extract":
            return poll.extract(conn, s3, window, connect(stack, window["dataset"]))
        if operation == "verify":
            poll.verify(s3, window, ref)
            return ref
        if operation == "publish":
            return poll.publish(conn, s3, window, ref)
        raise ValueError(operation)


def historical(operation, window, ref=None):
    from uuid import UUID

    keys = (
        UUID(window["request_id"]),
        datetime.fromisoformat(window["start"]),
        datetime.fromisoformat(window["end"]),
    )
    with db() as conn, closing(storage()) as s3:
        row = conn.execute(
            """SELECT p.target_ref,p.manifest_sha256,h.batch_id FROM control.replay_input r
             JOIN control.poll_history h USING (batch_id) JOIN control.data_batch b USING (batch_id)
             JOIN control.data_publication p USING (batch_id)
             WHERE r.request_id=%s AND r.interval_start=%s AND r.interval_end=%s
             AND r.interval_start=h.interval_start AND r.interval_end=h.interval_end
             AND r.contract_version=b.contract_version AND p.dataset='authorizations'
             AND p.target_type='BRONZE' AND p.status='COMMITTED' AND r.manifest_sha256=p.manifest_sha256""",
            keys,
        ).fetchone()
        if not row or not row[0].startswith("s3://bronze/payments/authorizations/"):
            raise ValueError("Sin manifest autorizado para este intervalo")
        source = {"key": row[0].removeprefix("s3://bronze/"), "sha256": row[1].hex()}
        manifest = json.loads(poll.read(s3, source))
        cut = manifest["window"]
        if str(row[2]) != cut["batch_id"] or any(
            datetime.fromisoformat(cut[k]) != stamp
            for k, stamp in zip(("start", "end"), keys[1:], strict=True)
        ):
            raise ValueError("Ventana histórica incompatible")
        if operation == "verify":
            poll.verify(s3, cut, source)
            return source
        if operation == "replay":
            if ref != source:
                raise ValueError("Cambió la referencia histórica")
            tables = poll.verify(s3, cut, source)
            raw = poll.encode(
                {
                    "input": ref,
                    "count": tables[poll.AUTH]["count"],
                    "versions": tables[poll.AUTH]["versions"],
                }
            )
            target = f"replay/{keys[0]}/{row[2]}/{ref['sha256']}.json"
            from botocore.exceptions import ClientError

            try:
                return poll.put(s3, target, raw)
            except ClientError as exc:
                if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                    raise
                import hashlib

                existing = dict(key=target, sha256=hashlib.sha256(raw).hexdigest(), bytes=len(raw))
                poll.read(s3, existing)
                return existing
        if operation == "record":
            if json.loads(poll.read(s3, ref))["input"] != source:
                raise ValueError("Salida de replay incompatible")
            conn.execute(
                """INSERT INTO control.replay_result(request_id,interval_start,interval_end,result_ref,digest)
                VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                (*keys, ref["key"], bytes.fromhex(ref["sha256"])),
            )
            return str(row[2])
        raise ValueError(operation)
