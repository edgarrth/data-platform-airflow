"""P24. Compactación aislada. Las referencias publicadas permanecen de sólo lectura."""

from contextlib import closing
from uuid import uuid4

from psycopg.types.json import Jsonb

from ..python.processing.plans import digest
from . import lab, runtime
from .readers import versions


def check(frame, expected):
    if lab.fingerprint(frame.select(*lab.FIELDS.split(",")).collect()) != expected:
        raise ValueError("La compactación alteró los datos")


def iceberg(spark, source):
    table = source["table"]

    def frozen(version):
        return spark.sql(f"SELECT {lab.FIELDS} FROM {table} VERSION AS OF {int(source[version])}")

    data = frozen("current")
    check(data, source["after"])
    name = "lab.compacted_payments_" + uuid4().hex
    ref = "lake." + name
    data.repartition(4).writeTo(ref).using("iceberg").tableProperty("format-version", "2").create()

    def inventory():
        return dict(
            snapshot=spark.sql(f"SELECT snapshot_id FROM {ref}.refs WHERE name='main'").first()[0],
            files=spark.table(ref + ".files").count(),
        )

    before = inventory()
    reader = spark.sql(f"SELECT * FROM {ref} VERSION AS OF {before['snapshot']}")
    check(reader, source["after"])
    spark.sql(f"""CALL lake.system.rewrite_data_files(table=>'{name}',options=>map(
        'min-input-files','2','rewrite-all','true','target-file-size-bytes','134217728'))""").collect()
    spark.sql(f"CALL lake.system.rewrite_manifests(table=>'{name}')").collect()
    after = inventory()
    if after["files"] >= before["files"] or after["snapshot"] == before["snapshot"]:
        raise ValueError("No se compactaron los ficheros Iceberg")
    check(reader, source["after"])
    check(spark.table(ref), source["after"])
    check(spark.sql(f"SELECT * FROM {ref} VERSION AS OF {before['snapshot']}"), source["after"])
    for which, signature in (("original", "before"), ("current", "after")):
        check(frozen(which), source[signature])
    return dict(
        table=ref,
        before=before,
        after=after,
        protected=[source["original"], source["current"]],
        expired=0,
        reader_verified=True,
        sha256=source["after"],
    )


def delta(spark, source, run):
    space = f"runs/{run.hex}/{uuid4().hex}"
    uri = "s3a://format-lab/" + space
    path = uri + "/delta"
    ref = f"delta.`{path}`"

    def frozen(version):
        return (
            spark.read.format("delta")
            .option("versionAsOf", int(source[version]))
            .load(source["table"].replace("s3://", "s3a://"))
        )

    def inventory():
        return dict(
            version=spark.sql(f"DESCRIBE HISTORY {ref} LIMIT 1").first()["version"],
            files=len(spark.read.format("delta").load(path).inputFiles()),
        )

    data = frozen("current")
    check(data, source["after"])
    # Esta versión del motor toma la retención de la propiedad de tabla.
    retention = "interval 7 days"
    data.repartition(4).write.format("delta").option(
        "delta.deletedFileRetentionDuration", retention
    ).mode("errorifexists").save(path)
    if (
        spark.sql(f"DESCRIBE DETAIL {ref}")
        .first()["properties"]
        .get("delta.deletedFileRetentionDuration")
        != retention
    ):
        raise ValueError("Retención Delta no confirmada")
    before = inventory()
    reader = spark.read.format("delta").option("versionAsOf", before["version"]).load(path)
    check(reader, source["after"])
    spark.sql(f"OPTIMIZE {ref}").collect()
    check(reader, source["after"])
    after = inventory()
    if after["files"] >= before["files"] or after["version"] <= before["version"]:
        raise ValueError("No se compactaron los ficheros Delta")
    candidates = spark.sql(f"VACUUM {ref} DRY RUN").count()
    for info in (before, after):
        check(
            spark.read.format("delta").option("versionAsOf", info["version"]).load(path),
            source["after"],
        )
    for which, signature in (("original", "before"), ("current", "after")):
        check(frozen(which), source[signature])
    root = source["table"].removeprefix("s3://format-lab/").removesuffix("/delta") + "/parquet/"
    files = []
    with closing(lab.client()) as s3:
        for entry in source["parquet"]:
            key = entry["key"]
            if not key.startswith(root) or "/" in key[len(root) :] or not key.endswith(".parquet"):
                raise ValueError("Parte Parquet ajena al experimento")
            actual = s3.head_object(Bucket="format-lab", Key=key)
            if (actual["ETag"], actual["ContentLength"]) != (entry["etag"], entry["bytes"]):
                raise ValueError("El manifiesto de Parquet cambió")
            files.append("s3a://format-lab/" + key)
        original = spark.read.parquet(*files)
        check(original, source["after"])
        original.coalesce(1).write.mode("errorifexists").parquet(uri + "/parquet")
        items = s3.list_objects_v2(Bucket="format-lab", Prefix=space + "/parquet/")["Contents"]
        parts = [
            dict(key=r["Key"], bytes=r["Size"], etag=r["ETag"])
            for r in items
            if r["Key"].endswith(".parquet")
        ]
        if len(parts) != 1:
            raise ValueError("Salida Parquet inesperada")
        check(spark.read.parquet(uri + "/parquet"), source["after"])
        check(original, source["after"])
        check(spark.read.parquet(*files), source["after"])
    return dict(
        table=path,
        before=before,
        after=after,
        protected=[source["original"], source["current"]],
        vacuum_dry_run=candidates,
        retention=retention,
        removed=0,
        reader_verified=True,
        parquet=dict(before=len(files), after=parts),
        sha256=source["after"],
    )


def execute(operation, run):
    if operation not in ("P24_ICEBERG", "P24_DELTA"):
        raise ValueError("Operación desconocida")
    with runtime.control() as db:
        db.execute("SELECT pg_advisory_lock(hashtextextended(%s,0))", (str(run),))
        a, b = versions(db, run)
        if db.execute(
            "SELECT 1 FROM control.operation_report WHERE process=%s AND run_id=%s",
            (operation, str(run)),
        ).fetchone():
            return
        spark = runtime.session("compact") if operation == "P24_ICEBERG" else lab.delta_session()
        try:
            result = iceberg(spark, a) if operation == "P24_ICEBERG" else delta(spark, b, run)
            db.execute(
                "INSERT INTO control.operation_report(process,run_id,results) VALUES (%s,%s,%s)",
                (operation, str(run), Jsonb(dict(report=result, hash=digest(result).hex()))),
            )
        finally:
            spark.stop()


def verify(db, run):
    a, b = versions(db, run)
    result = {}
    for op, source in (("P24_ICEBERG", a), ("P24_DELTA", b)):
        (item,) = db.execute(
            "SELECT results FROM control.operation_report WHERE process=%s AND run_id=%s",
            (op, str(run)),
        ).fetchone()
        data = item["report"]
        if (
            item["hash"] != digest(data).hex()
            or data["sha256"] != source["after"]
            or data["protected"] != [source["original"], source["current"]]
        ):
            raise ValueError("El informe de mantenimiento no corresponde a la entrada")
        result[op] = item["hash"]
    return result
