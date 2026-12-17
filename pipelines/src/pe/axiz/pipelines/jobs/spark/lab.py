"""P13 y P21-P25. Un espacio de trabajo por experimento y un JVM por formato."""

import base64
import json
import os
import resource
import time
from contextlib import closing
from decimal import Decimal
from uuid import UUID, uuid4, uuid5

from psycopg.types.json import Jsonb

from ..python.governance.lineage_transport import spark_settings
from ..python.operations.lab_storage import client, credentials
from ..python.processing.financial import latest
from ..python.processing.plans import digest
from ..python.streaming.dispatch import records
from . import runtime

COLUMNS = "transaction_id STRING, amount DECIMAL(18,2), currency STRING, source_version BIGINT"
FIELDS = "transaction_id,amount,currency,source_version"


def delta_session():
    from pyspark.sql import SparkSession

    settings = {
        "spark.driver.host": os.getenv("EDEP_DRIVER_HOST", "airflow-worker"),
        "spark.driver.bindAddress": "0.0.0.0",
        "spark.ui.enabled": "false",
        "spark.cores.max": "2",
        "spark.executor.cores": "1",
        "spark.executor.memory": "768m",
        "spark.sql.shuffle.partitions": "2",
        "spark.sql.session.timeZone": "UTC",
        "spark.databricks.delta.snapshotPartitions": "2",
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.redaction.regex": "(?i)secret|password|token|access[.]?key|credential|jaas",
        **spark_settings(),
    }
    settings.update(storage_options())
    spark = SparkSession.builder.appName("edep-format-lab").config(map=settings).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def storage_options():
    key, secret, token = credentials()
    return {
        "spark.hadoop.fs.s3a." + k: v
        for k, v in {
            "endpoint": "http://rustfs:9000",
            "endpoint.region": "us-east-1",
            "path.style.access": "true",
            "connection.ssl.enabled": "false",
            "aws.credentials.provider": "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            "access.key": key,
            "secret.key": secret,
            "session.token": token,
        }.items()
    }


def totals_by_currency(rows):
    totals = {}
    for _, amount, currency, _ in rows:
        totals[currency] = totals.get(currency, Decimal(0)) + amount
    return {currency: format(amount, ".2f") for currency, amount in totals.items()}


def fingerprint(rows):
    return digest(sorted((k, format(v, ".2f"), c, int(n)) for k, v, c, n in rows)).hex()


def cut(db, run):
    prior = db.execute(
        "SELECT input_ref FROM control.lab_experiment WHERE experiment=%s AND process IN ('P21','P22') LIMIT 1",
        (run,),
    ).fetchone()
    if prior:
        return prior[0]
    frozen = checkpoint(db, run, "P21", "plan") or checkpoint(db, run, "P22", "plan")
    return frozen["input"] if frozen else latest(db)["payments"]


def checkpoint(db, run, process, phase, value=None):
    key = f"{run}/{phase}"
    if value is not None:
        db.execute(
            """INSERT INTO control.operation_report(process,run_id,results)
            VALUES(%s,%s,%s) ON CONFLICT DO NOTHING""",
            (process, key, Jsonb(value)),
        )
    row = db.execute(
        "SELECT results FROM control.operation_report WHERE process=%s AND run_id=%s",
        (process, key),
    ).fetchone()
    if value is not None and (not row or row[0] != value):
        raise ValueError("COMMIT_UNKNOWN: registro de laboratorio divergente")
    return row[0] if row else None


def data(ref):
    with runtime.warehouse() as target:
        rows = target.execute(
            """SELECT entity_key,(payload->>'amount')::numeric(18,2),payload->>'currency',(payload->>'source_version')::bigint
          FROM silver_store.projection WHERE dataset='payments' AND publication_id=%s AND snapshot_id=%s ORDER BY entity_key LIMIT 10000""",
            (ref["plan"], ref["snapshots"]["payments"]),
        ).fetchall()
    if len(rows) < 3 or len(rows) != len({r[0] for r in rows}):
        raise ValueError("Input de laboratorio incompleto")
    return rows


def lifecycle(spark, process, run, ref, db):
    iceberg = process == "P21"
    space = f"runs/{run.hex}/{uuid5(run, process).hex}"
    uri = "s3a://format-lab/" + space
    path = uri + "/delta"
    table = "lake.lab.payments_" + space.split("/")[-1] if iceberg else f"delta.`{path}`"
    rows = data(ref)
    first, deleted = rows[:2]
    change = (first[0], first[1] + Decimal("1.00"), first[2], first[3] + 1)
    extra = ("lab_" + first[0], Decimal("5.75"), first[2], 1)
    expected = fingerprint([change, extra, *rows[2:]])
    sql = spark.sql

    def version():
        return (
            sql(f"SELECT snapshot_id FROM {table}.refs WHERE name='main'").first()[0]
            if iceberg
            else sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]
        )

    intent = dict(input=ref, table=table, before=fingerprint(rows), after=expected)
    prior = checkpoint(db, run, process, "plan")
    checkpoint(db, run, process, "plan", intent)
    if prior:
        initial = checkpoint(db, run, process, "initial")
        if not initial:
            raise ValueError("COMMIT_UNKNOWN: versión de partida ausente")
        original = initial["version"]
        if "lab_note" not in sql(f"SELECT * FROM {table} LIMIT 0").columns:
            raise ValueError("COMMIT_UNKNOWN: migración incompleta")
        if iceberg:
            specs = sql(f"SHOW CREATE TABLE {table}").first()[0]
            if "bucket(4, transaction_id)" not in specs:
                raise ValueError("COMMIT_UNKNOWN: partición sin evolucionar")
    else:
        if iceberg:
            sql("CREATE NAMESPACE IF NOT EXISTS lake.lab")
        sql(
            f"CREATE TABLE {table} ({COLUMNS}) USING {'iceberg' if iceberg else 'delta'}"
            + (" TBLPROPERTIES ('format-version'='2')" if iceberg else "")
        )
        spark.createDataFrame(rows, COLUMNS).createOrReplaceTempView("lab_input")
        sql(f"INSERT INTO {table} SELECT * FROM lab_input")
        original = version()
        checkpoint(db, run, process, "initial", dict(version=original))
        spark.createDataFrame([change, extra], COLUMNS).createOrReplaceTempView("lab_changes")
        sql(f"""MERGE INTO {table} t USING lab_changes s ON t.transaction_id=s.transaction_id
          WHEN MATCHED AND s.source_version>t.source_version THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
        # El analizador de Delta no resuelve parámetros con nombre dentro de DELETE.
        encoded = deleted[0].encode("utf-8").hex().upper()
        sql(f"DELETE FROM {table} WHERE hex(transaction_id)='{encoded}'")
        sql(f"ALTER TABLE {table} ADD COLUMNS (lab_note STRING)")
        if iceberg:
            sql(f"ALTER TABLE {table} ADD PARTITION FIELD bucket(4,transaction_id)")
    current = version()
    old = (
        sql(f"SELECT {FIELDS} FROM {table} VERSION AS OF {original}")
        if iceberg
        else spark.read.format("delta")
        .option("versionAsOf", original)
        .load(path)
        .select(*FIELDS.split(","))
    )
    before = fingerprint(old.collect())
    started = time.monotonic()
    final = sql(f"SELECT {FIELDS} FROM {table}")
    final_rows = final.collect()
    actual = fingerprint(final_rows)
    seconds = time.monotonic() - started
    if before != fingerprint(rows) or current == original or actual != expected:
        raise ValueError("Hash de la versión de laboratorio incorrecto")
    checkpoint(db, run, process, "committed", dict(version=current, checksum=actual))
    result = dict(
        original=original,
        current=current,
        table=table if iceberg else path.replace("s3a://", "s3://"),
        before=before,
        after=actual,
        records=len(final_rows),
        totals=totals_by_currency(final_rows),
        spark_read_s=seconds,
    )
    if not iceberg:
        with closing(client()) as s3:
            existing = s3.list_objects_v2(
                Bucket="format-lab", Prefix=space + "/parquet/", MaxKeys=1
            )["KeyCount"]
        if not existing:
            final.write.mode("errorifexists").parquet(uri + "/parquet")
        if fingerprint(spark.read.parquet(uri + "/parquet").collect()) != actual:
            raise ValueError("Diferencia de Parquet")
        with closing(client()) as s3:
            objects = [
                obj
                for page in s3.get_paginator("list_objects_v2").paginate(
                    Bucket="format-lab", Prefix=space + "/"
                )
                for obj in page.get("Contents", [])
            ]
            result["parquet"] = [
                dict(key=o["Key"], bytes=o["Size"], etag=o["ETag"])
                for o in objects
                if o["Key"].endswith(".parquet")
                and o["Key"].startswith(space + "/parquet/")
                and "/_temporary/" not in o["Key"]
            ]
            if not result["parquet"] or not any(
                o["Key"].endswith(f"_delta_log/{current:020}.json") for o in objects
            ):
                raise ValueError("Manifiesto de ficheros incompleto")
    if version() != current:
        raise ValueError("COMMIT_UNKNOWN: versión sustituida durante la lectura")
    result["reconciled"] = bool(prior)
    return result


def replay(spark, db, run):
    from . import correlation, microbatch

    events = []
    prefix = f"replay/{run.hex}/{uuid4().hex}"
    root = "s3a://format-lab/" + prefix
    windows = db.execute("""SELECT w.window_id,w.generation,w.dataset FROM control.stream_window w JOIN control.transport_outbox o USING(window_id)
      WHERE w.dataset='payments.replay.v1' AND o.dispatched_at IS NOT NULL AND o.quarantined_at IS NULL ORDER BY w.closed_at LIMIT 12""").fetchall()
    if not windows:
        raise ValueError("No hay ventanas replay confirmadas")
    rows = []
    with closing(runtime.storage()) as source, closing(client()) as s3:
        refs, streams = correlation.capture(db, source, s3, prefix)
        for key, generation, topic in windows:
            lines = []
            for record in records(
                db, source, dict(window_id=str(key), generation=str(generation), dataset=topic)
            ):
                event = json.loads(base64.b64decode(record["value"], validate=True))
                events.append(microbatch.normalize(event))
                row = (
                    event["transaction_id"],
                    Decimal(event["amount"]),
                    event["currency"],
                    event["source_version"],
                )
                rows.append(row)
                lines.append(
                    json.dumps(dict(zip(FIELDS.split(","), row, strict=True)), default=str)
                )
            s3.put_object(
                Bucket="format-lab",
                Key=prefix + "/input/" + str(key) + ".json",
                Body=("\n".join(lines) + "\n").encode(),
                IfNoneMatch="*",
            )
        s3.put_object(
            Bucket="format-lab",
            Key=prefix + "/state-input/events.json",
            Body=("".join(json.dumps(event) + "\n" for event in events)).encode(),
            IfNoneMatch="*",
        )
    stream = (
        spark.readStream.schema(COLUMNS.replace("DECIMAL(18,2)", "STRING"))
        .json(root + "/input")
        .selectExpr(
            "transaction_id",
            "cast(amount AS DECIMAL(18,2)) AS amount",
            "currency",
            "source_version",
        )
    )
    query = (
        stream.writeStream.format("parquet")
        .option("path", root + "/output")
        .option("checkpointLocation", root + "/checkpoint")
        .trigger(availableNow=True)
        .start()
    )
    if not query.awaitTermination(600):
        query.stop()
        raise TimeoutError("Replay inconcluso")
    output = spark.read.parquet(root + "/output").select(*FIELDS.split(","))
    if fingerprint(output.collect()) != fingerprint(rows):
        raise ValueError("Paridad de replay fallida")
    return dict(windows=[str(row[0]) for row in windows], correlation=refs), dict(
        correlation=correlation.execute(spark, root, streams),
        path=root,
        rows=len(rows),
        checksum=fingerprint(rows),
        query_id=str(query.id),
        stateful=microbatch.execute(spark, root, events),
    )


def save(db, run, process, ref, result):
    db.execute(
        """INSERT INTO control.lab_experiment(experiment,process,input_ref,result,sha256)
        VALUES(%s,%s,%s,%s,%s)""",
        (run, process, Jsonb(ref), Jsonb(result), digest([ref, result])),
    )


def execute(process, run):
    if process not in ("P13", "P21", "P22") or not isinstance(run, UUID):
        raise ValueError("Proceso no permitido")
    with runtime.control() as db:
        db.execute("SELECT pg_advisory_lock(hashtextextended(%s,0))", (str(run),))
        if db.execute(
            "SELECT 1 FROM control.lab_experiment WHERE experiment=%s AND process=%s",
            (run, process),
        ).fetchone():
            return
        spark = (
            delta_session() if process == "P22" else runtime.session("lab", lab=process == "P13")
        )
        start = time.monotonic()
        try:
            if process == "P13":
                ref, result = replay(spark, db, run)
            else:
                ref = cut(db, run)
                result = lifecycle(spark, process, run, ref, db)
            result.update(
                seconds=time.monotonic() - start,
                driver_python_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            )
            save(db, run, process, ref, result)
            print("LAB", process, run, result.get("after", result.get("checksum")))
        finally:
            spark.stop()
