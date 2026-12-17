"""Escritor exclusivo de Silver, con recuperación entre Iceberg, proyección y control."""

import json
from contextlib import closing

from psycopg.types.json import Jsonb
from pyspark.sql import functions as F

from ..python.processing.conformance import Rejection, history, key_map
from ..python.processing.plans import digest
from . import facts, runtime, sources
from .incremental import materialize

SCHEMAS = {
    "customers": "customer_id string,segment string,country string,source_version bigint,updated_at string,deleted boolean",
    "merchants": "merchant_id string,name_synthetic string,mcc string,status string,source_version bigint,updated_at string,deleted boolean",
    "cards": "card_id string,customer_id string,product string,status string,source_version bigint,updated_at string",
    "terminals": "terminal_id string,merchant_id string,location_code string,source_version bigint,updated_at string",
    "profiles": "business_id string,customer_ref string,segment string,country string,business_date date",
    "fx_rates": "business_id string,currency string,target_currency string,business_date date,rate decimal(18,8)",
}
KEYS = {
    "merchant_history": "record_id",
    "customer_history": "record_id",
    "entity_key_map": "mapping_id",
    "customers": "customer_id",
    "merchants": "merchant_id",
    "cards": "card_id",
    "terminals": "terminal_id",
    "profiles": "business_id",
    "fx_rates": "business_id",
    "authorizations": "authorization_id",
    "payments": "transaction_id",
    "settlements": "settlement_id",
    "disputes": "dispute_id",
}


def references(spark, db, s3, inputs):
    values = sources.references(db, s3, inputs)
    # Las primeras semillas del laboratorio se publicaron sin effective_at.
    # El calendario del lote REST congelado comienza el primer día de esa semilla.
    import re
    from datetime import datetime, time
    from zoneinfo import ZoneInfo

    from ..python.operations.historical import protect_merchant_history
    from ..python.processing.conformance import utc

    with runtime.warehouse() as target:
        protect_merchant_history(db, target, inputs, values["merchants"].values())
    if not values["fx_rates"]:
        raise Rejection("EMPTY_REFERENCE", {"_entity": "fx_rates"})
    origin = datetime.combine(
        min(r["business_date"] for r in values["fx_rates"].values()),
        time.min,
        tzinfo=ZoneInfo("America/Lima"),
    )
    patterns = {
        "customer_id": "CUST-[0-9]{6}",
        "merchant_id": "MER-[0-9]{5}",
        "terminal_id": "TERM-[0-9]{6}",
        "card_id": "tok_[0-9]{6}",
    }
    frames = {}
    timelines = {}
    for name, schema in SCHEMAS.items():
        if not values[name]:
            raise Rejection("EMPTY_REFERENCE", {"_entity": name})
        rows = list(values[name].values())
        key = KEYS[name]
        if key in patterns:
            for row in rows:
                if (
                    "effective_at" not in row
                    and row["source_version"] == 1
                    and re.fullmatch(patterns[key], row[key])
                ):
                    row["effective_at"] = origin
        if name in ("customers", "merchants"):
            timeline = history(name, rows)
            timelines[name] = timeline
            extra = "valid_from timestamp,valid_to timestamp,is_current boolean,record_id string"
            extended = schema + "," + extra + ",attribute_hash string,source_system string"
            if name == "customers":
                extended += ",monthly_income decimal(18,2)"
            versions = spark.createDataFrame(timeline, extended)
            frames[name[:-1] + "_history"] = (versions, "record_id")
            df = versions.drop("attribute_hash", "source_system", "monthly_income")
            key = "record_id"
        else:
            if name in {"cards", "terminals"}:
                for row in rows:
                    row["valid_from"] = utc(
                        row.get("deleted_at") or row.get("effective_at") or row["updated_at"], row
                    )
                    row["_deleted"] = row.get("deleted_at") is not None
                schema += ",valid_from timestamp,_deleted boolean"
            df = spark.createDataFrame(rows, schema)
            if "source_version" in df.columns:
                from pyspark.sql.window import Window

                by_key = Window.partitionBy(key).orderBy("valid_from", "source_version")
                df = df.withColumn("valid_to", F.lead("valid_from").over(by_key))
                if df.where("valid_from IS NULL OR valid_to<=valid_from").take(1):
                    raise Rejection("OVERLAPPING_HISTORY", {"_entity": name})
                df = (
                    df.where("NOT _deleted")
                    .drop("_deleted")
                    .withColumn("is_current", F.col("valid_to").isNull())
                    .withColumn("record_id", F.concat_ws(":", key, "source_version"))
                )
                key = "record_id"
        frames[name] = (df, key)
    links = key_map(
        timelines["customers"],
        timelines["merchants"],
        values["profiles"].values(),
        (row.asDict() for row in frames["terminals"][0].toLocalIterator()),
    )
    frames["entity_key_map"] = (
        spark.createDataFrame(
            links,
            "mapping_id string,source_system string,entity_type string,source_key string,canonical_key string,valid_from timestamp,valid_to timestamp",
        ),
        "mapping_id",
    )
    for child, parent, key in (
        ("cards", "customers", "customer_id"),
        ("terminals", "merchants", "merchant_id"),
    ):
        if (
            frames[child][0]
            .where("is_current")
            .join(frames[parent][0].where("is_current"), key, "left_anti")
            .take(1)
        ):
            raise Rejection("PENDING_REFERENCE", {"_entity": child})
    return frames


def merge(spark, name, df, key):
    if name not in KEYS or key not in (KEYS[name], "record_id"):
        raise ValueError("Destino no registrado")
    _, result = materialize(spark, "lake.silver." + name, df, (key,), partition=True)
    return result["snapshot"]


def project(spark, plan, snapshots, keys):
    checksum = digest(snapshots)
    with runtime.warehouse() as target, target.transaction():
        target.execute(
            "INSERT INTO ops.publication_ledger(publication_id,batch_id,checksum) VALUES (%s,%s,%s)",
            (plan, plan, checksum),
        )
        counts = {}
        for name, snapshot in snapshots.items():
            df = spark.sql(f"SELECT * FROM lake.silver.{name} VERSION AS OF {int(snapshot)}")
            key = keys[name]
            rows = df.select(key, F.to_json(F.struct("*")).alias("payload"))
            count = 0
            with (
                target.cursor() as cur,
                cur.copy(
                    "COPY silver_store.projection(publication_id,dataset,snapshot_id,entity_key,payload) FROM STDIN"
                ) as copy,
            ):
                for k, body in rows.toLocalIterator():
                    copy.write_row((plan, name, snapshot, k, body))
                    count += 1
            if not count:
                raise ValueError("Proyección sin registros")
            counts[name] = count
        return counts


def execute(plan):
    with runtime.control() as db, closing(runtime.storage()) as s3:
        dataset, inputs, revision, sha = db.execute(
            "SELECT dataset,inputs,revision,input_hash FROM control.silver_plan WHERE plan_id=%s",
            (plan,),
        ).fetchone()
        if digest(inputs) != sha:
            raise ValueError("Plan modificado")
        db.execute("SELECT pg_advisory_lock(hashtextextended(%s,0))", ("silver." + dataset,))
        if db.execute("SELECT 1 FROM control.silver_commit WHERE plan_id=%s", (plan,)).fetchone():
            return
        if db.execute(
            """SELECT 1 FROM control.silver_plan p JOIN control.silver_commit c USING(plan_id)
          WHERE dataset=%s AND revision>%s""",
            (dataset, revision),
        ).fetchone():
            raise ValueError("Versión sustituida")
        with runtime.warehouse() as target:
            prior = target.execute(
                """SELECT dataset,snapshot_id,count(*) FROM silver_store.projection WHERE publication_id=%s GROUP BY dataset,snapshot_id""",
                (plan,),
            ).fetchall()
        if prior:
            snapshots = {k: s for k, s, n in prior}
            counts = {k: n for k, s, n in prior}
        else:
            spark = runtime.session(dataset)
            try:
                spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
                if dataset == "settlements":
                    from .settlement_inputs import process

                    snapshot = process(spark, db, s3, inputs, plan, revision)
                    snapshots = {"settlements": snapshot}
                    counts = project(spark, plan, snapshots, KEYS)
                else:
                    frames = {
                        "references": references,
                        "authorizations": facts.authorizations,
                        "payments": facts.payments,
                        "disputes": facts.disputes,
                    }[dataset](spark, db, s3, inputs)
                    snapshots = {
                        name: merge(spark, name, df, key) for name, (df, key) in frames.items()
                    }
                    counts = project(
                        spark, plan, snapshots, {name: key for name, (_, key) in frames.items()}
                    )
            except Rejection as error:
                with db.transaction():
                    db.execute(
                        """INSERT INTO control.silver_rejection(plan_id,rule_id,record_hash,source_ref)
                        VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                        (plan, error.rule, error.digest, Jsonb(error.ref)),
                    )
                raise
            finally:
                spark.stop()
        with db.transaction():
            db.execute(
                "INSERT INTO control.silver_commit(plan_id,snapshots,counts,checksum) VALUES (%s,%s,%s,%s)",
                (plan, Jsonb(snapshots), Jsonb(counts), digest(snapshots)),
            )
            db.execute(
                """INSERT INTO control.metadata_outbox(event_id,entity_key,event_type,payload)
              VALUES (%s,%s,'SILVER_COMMITTED',%s)""",
                (
                    plan,
                    "silver." + dataset,
                    Jsonb(dict(plan_id=str(plan), snapshots=snapshots, counts=counts)),
                ),
            )
        print("SILVER_COMMITTED", dataset, json.dumps(counts, sort_keys=True))
