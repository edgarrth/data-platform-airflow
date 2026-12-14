"""Versiones inmutables para la publicación Silver. Los XCom llevan sólo el identificador."""

import hashlib
import json
from uuid import uuid4

BRONZE = {
    "references": ("master_data", "customer_fx"),
    "authorizations": ("authorizations",),
    "payments": (),
    "settlements": ("settlements", "fees", "adjustments"),
    "disputes": ("disputes",),
}
CDC = {
    "references": ("customers", "merchants"),
    "authorizations": ("authorizations",),
    "disputes": ("disputes", "investigations"),
}
PREVIOUS = {
    "references": (),
    "authorizations": ("references",),
    "payments": ("authorizations", "references"),
    "settlements": ("payments",),
    "disputes": ("payments",),
}


def digest(obj):
    return hashlib.sha256(
        json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).digest()


def freeze(conn, dataset):
    from psycopg.types.json import Jsonb

    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        publications = {}
        for name in BRONZE[dataset]:
            rows = conn.execute(
                """SELECT p.batch_id,p.target_ref,p.manifest_sha256 FROM control.data_publication p
            JOIN control.data_batch b USING(batch_id) WHERE p.dataset=%s AND p.status='COMMITTED' AND p.target_type='BRONZE'
            AND b.state='COMMITTED' AND p.target_ref=b.manifest_uri ORDER BY p.committed_at,p.batch_id""",
                (name,),
            ).fetchall()
            if not rows:
                return None
            publications[name] = [
                dict(batch=str(batch), uri=uri, sha256=sha.hex()) for batch, uri, sha in rows
            ]
        snapshots = {}
        for name in PREVIOUS[dataset]:
            row = conn.execute(
                """SELECT c.snapshots FROM control.silver_commit c JOIN control.silver_plan p USING(plan_id)
              WHERE dataset=%s ORDER BY revision DESC LIMIT 1""",
                (name,),
            ).fetchone()
            if not row:
                return None
            snapshots.update(row[0])
        streams = {}
        for name in CDC.get(dataset, ()) + (("payments",) if dataset == "payments" else ()):
            topic = (
                "payments.events.v1"
                if name == "payments"
                else (
                    "cdc.mongo.source_disputes."
                    if name in {"disputes", "investigations"}
                    else "cdc.pg.source.payments."
                )
                + name
            )
            rows = conn.execute(
                """SELECT w.window_id,w.generation,o.dispatched_at,c.comparison FROM control.stream_window w
               JOIN control.transport_outbox o USING(window_id) LEFT JOIN control.cdc_validation c USING(window_id)
               WHERE w.dataset=%s AND w.closed_at IS NOT NULL ORDER BY w.closed_at,w.window_id""",
                (topic,),
            ).fetchall()
            if not rows or any(
                not delivered or (name != "payments" and not comparison)
                for _, _, delivered, comparison in rows
            ):
                return None
            streams[name] = [
                dict(window_id=str(window), generation=str(generation), dataset=topic)
                for window, generation, _, _ in rows
            ]
        inputs = dict(publications=publications, snapshots=snapshots, streams=streams, version=2)
        sha = digest(inputs)
        conn.execute(
            """INSERT INTO control.silver_plan(plan_id,dataset,inputs,input_hash) VALUES (%s,%s,%s,%s)
            ON CONFLICT(dataset,input_hash) DO NOTHING""",
            (uuid4(), dataset, Jsonb(inputs), sha),
        )
        key, emitted = conn.execute(
            """SELECT p.plan_id,c.emitted_at FROM control.silver_plan p LEFT JOIN control.silver_commit c USING(plan_id)
          WHERE p.dataset=%s AND p.input_hash=%s""",
            (dataset, sha),
        ).fetchone()
        return str(key) if not emitted else None


def submit(plan, *, gold=False, stage=False, operation=None):
    """El CLI recibe sólo el UUID de un plan confirmado, nunca rutas de origen ni claves."""
    import os
    import subprocess
    from uuid import UUID

    if operation not in (
        None,
        "F02",
        "M07",
        "M07_BATCH",
        "P13",
        "P21",
        "P22",
        "P24_ICEBERG",
        "P24_DELTA",
        "P09",
        "P27",
        "P16",
        "M01",
    ):
        raise ValueError("Operación de Spark no permitida")
    env = {k: os.environ[k] for k in ("HOME", "JAVA_HOME", "SPARK_HOME", "PATH")}
    env.update(
        PYSPARK_PYTHON="/usr/local/bin/python3",
        PYSPARK_DRIVER_PYTHON=os.getenv("PYSPARK_DRIVER_PYTHON", "/usr/local/bin/python3"),
        SPARK_SUBMIT_OPTS="-Duser.home=/tmp",
        HADOOP_USER_NAME="airflow",
        LANG="C.UTF-8",
    )
    if "EDEP_DRIVER_HOST" in os.environ:
        env["EDEP_DRIVER_HOST"] = os.environ["EDEP_DRIVER_HOST"]
        env["PYTHONPATH"] = os.environ["EDEP_DRIVER_PATH"]
    jars = "/opt/edep/iceberg-spark.jar,/opt/edep/iceberg-aws.jar"
    if operation in ("P13", "P22", "P24_DELTA"):
        from pathlib import Path

        paths = sorted(Path("/opt/edep/delta").glob("*.jar"))
        if len(paths) != 4:
            raise ValueError("Classpath Delta incompleto")
        if operation == "P13":
            storage = [str(p) for p in paths if p.name.startswith(("bundle-", "hadoop-aws-"))]
            if len(storage) != 2:
                raise ValueError("Classpath S3A incompleto")
            jars += "," + ",".join(storage)
        else:
            jars = ",".join(map(str, paths))
    subprocess.run(
        [
            "/opt/spark/bin/spark-submit",
            "--master",
            "spark://spark-master:7077",
            "--conf",
            "spark.jars.ivy=/tmp/ivy",
            *(
                [
                    "--conf",
                    "spark.driver.port=39001",
                    "--conf",
                    "spark.driver.blockManager.port=39002",
                    "--conf",
                    "spark.port.maxRetries=0",
                ]
                if "EDEP_DRIVER_HOST" in env
                else []
            ),
            "--jars",
            jars,
            "/opt/edep/jobs/spark/driver.py",
            *([operation] if operation else ["--stage"] if stage else ["--gold"] if gold else []),
            str(UUID(plan)),
        ],
        env=env,
        timeout=1350,
        check=True,
    )
