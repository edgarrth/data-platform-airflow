"""Sondas funcionales finitas del arranque. Publica evidencia sólo al concluir."""

import json
import os
import socket
import time
from datetime import UTC, datetime
from pathlib import Path

import requests
from confluent_kafka import Consumer, TopicPartition

from infrastructure.init import connectors, grafana, prometheus, start_jobs
from infrastructure.init.runtime import DB, kafka, mongo, pg, secret
from scripts.lakehouse import catalog

MOUNTS = Path(os.getenv("EDEP_READY_ROOT", "/"))
ROUTES = {
    "Airflow": 8080,
    "Origen y visor": 8000,
    "OpenMetadata": 8585,
    "Grafana": 3000,
    "Prometheus": 9090,
    "Mailpit": 8025,
    "Flink": 8081,
}


def get(url, **kwargs):
    response = requests.get(url, timeout=10, **kwargs)
    response.raise_for_status()
    return response.json()


def deliveries(counts):
    checks = {
        **{
            "cdc.pg.source.payments." + t: counts[t]
            for t in ("authorizations", "merchants", "customers")
        },
        f"cdc.mongo.{DB}.disputes": counts["disputes"],
        f"cdc.mongo.{DB}.investigations": 1,
        "payments.events.v1": counts["payments"],
        "authorizations.events.v1": counts["authorizations"],
    }
    deadline = time.monotonic() + 240
    consumer = Consumer({**kafka("reader"), "group.id": "ready", "enable.auto.commit": False})
    try:
        while time.monotonic() < deadline:
            with pg("platform_control", "grafana_reader", "metrics") as db:
                rows = db.execute(
                    "SELECT dataset,sum(record_count)::bigint FROM ops_reporting.stream GROUP BY dataset"
                ).fetchall()
            totals = dict(rows)
            if all(totals.get(topic, 0) >= n for topic, n in checks.items()):
                break
            time.sleep(5)
        else:
            raise TimeoutError("Bronze no alcanzó la captura inicial")
        for topic in checks:
            if not topic.startswith("cdc."):
                continue
            for i in range(3):
                part = TopicPartition(topic, i)
                low, high = consumer.get_watermark_offsets(part, timeout=6)
                if high > low:
                    consumer.assign([TopicPartition(topic, i, low)])
                    msg = consumer.poll(10)
                    if msg is None or msg.error() or not msg.value():
                        raise RuntimeError("Sin envelope CDC en " + topic)
                    body = json.loads(msg.value())
                    if not body.get("schema") or body["payload"]["op"] not in ("r", "c", "u", "d"):
                        raise RuntimeError("Envelope CDC no compatible")
                    break
            else:
                raise RuntimeError("Sin registros CDC en " + topic)
        return totals
    finally:
        consumer.close()


def probe():
    with pg("platform_control", "grafana_reader", "metrics") as db:
        rows = db.execute("SELECT counts FROM ops_reporting.seed").fetchall()
        if len(rows) != 1:
            raise ValueError("Se requiere un seed confirmado")
        counts = rows[0][0]
    with mongo("poll") as client:
        hello = client.admin.command("hello")
        if hello.get("setName") != "rs0" or not hello.get("isWritablePrimary"):
            raise RuntimeError("Réplica sin PRIMARY")
    with socket.create_connection(("sftp", 2222), timeout=5) as ssh:
        if not ssh.recv(100).startswith(b"SSH-2.0"):
            raise RuntimeError("SFTP no identificado")
    rest = get("http://source-api:8000/health/ready")
    connectors.configure()
    catalog.STORAGE = "http://rustfs:9000"
    catalog.CATALOG = "http://polaris:8181/api/catalog"
    catalog.OAUTH = catalog.CATALOG + "/v1/oauth/tokens"
    catalog.MANAGEMENT = "http://polaris:8181/api/management/v1"
    clients = catalog.provision_catalog(MOUNTS / "catalog")
    writer = MOUNTS / "spark/client.json"
    if not writer.exists():
        writer.write_text(json.dumps(clients["spark_writer"]))
    elif json.loads(writer.read_text()) != clients["spark_writer"]:
        raise RuntimeError("Identidad Spark inconsistente")
    for name in ("duckdb_reader", "pyiceberg_reader"):
        path = MOUNTS / "spark" / (name + ".json")
        if not path.exists():
            path.write_text(json.dumps(clients[name]))
        elif json.loads(path.read_text()) != clients[name]:
            raise RuntimeError("Identidad de lectura incompatible")
    dashboards = grafana.setup()
    from contextlib import closing

    from pe.axiz.pipelines.jobs.python.governance.access import (
        READER,
        check_reader,
        provision_reader,
    )
    from pe.axiz.pipelines.jobs.python.governance.catalog import Catalog, provision

    with closing(Catalog("edep", secret("om_admin").encode(), login_attempts=4)) as admin:
        provision(admin, secret("om_publish"))
        provision_reader(admin, secret("om_catalog_reader"))
    with closing(Catalog(READER, secret("om_catalog_reader").encode(), login_attempts=4)) as reader:
        namespace = reader.entity("databaseSchemas", "edep_lake.edep.gold")
        check_reader(reader, namespace, resource="databaseSchema")
    with closing(Catalog(login_attempts=4)) as publisher:
        publisher.entity("databaseSchemas", "edep_lake.edep.gold")
    workers = get("http://spark-master:8080/json/")["workers"]
    if len([w for w in workers if w["state"] == "ALIVE"]) != 2:
        raise RuntimeError("Faltan workers de Spark")
    flink = get("http://flink-jobmanager:8081/overview")
    if flink["taskmanagers"] < 1 or flink["slots-total"] < int(os.getenv("FLINK_TASK_SLOTS", "4")):
        raise RuntimeError("Capacidad insuficiente de Flink")
    stream = deliveries(counts)
    health = get("http://airflow-api-server:8080/api/v2/monitor/health")
    for key in ("scheduler", "metadatabase", "triggerer", "dag_processor"):
        if health.get(key, {}).get("status") != "healthy":
            raise RuntimeError("Airflow degradado en " + key)
    live_jobs = start_jobs.bootstrap()
    flink = get("http://flink-jobmanager:8081/overview")
    targets = prometheus.wait(get)
    get("http://mailpit:8025/api/v1/info")
    return {
        "status": "PASS",
        "observed_at": datetime.now(UTC).isoformat(),
        "seed": counts,
        "api_seed": rest["seed_id"],
        "bronze": stream,
        "dashboards": dashboards,
        "spark_workers": len(workers),
        "flink": flink,
        "flink_jobs": live_jobs,
        "prometheus_targets": targets,
        "routes": ROUTES,
    }


def main():
    os.umask(0o077)
    result = probe()
    target = MOUNTS / "reports/ready.json"
    staged = target.with_suffix(".tmp")
    staged.write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n")
    staged.replace(target)
    for name, port in ROUTES.items():
        print(f"{name:20} http://127.0.0.1:{port}")
    print("Internos: PostgreSQL, MongoDB, Kafka, Connect, Polaris y RustFS")
    print("Originales en s3://bronze/. Tablas Iceberg en s3://lakehouse/.")


if __name__ == "__main__":
    main()
