"""Ensayo reproducible sólo en un broker Kafka efímero, sin credenciales de desarrollo."""

import hashlib
import json
import math
import os
import socket
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

from scripts.rtm import ROOT, prepare

INPUT = "stream.benchmark.input.v1"
OUTPUT = "stream.benchmark.output.v1"
REPORTS = Path("artifacts/reports/stream-benchmark").resolve()


@contextmanager
def broker():
    image = next(
        line.split()[1]
        for line in Path("infrastructure/compose/events.yaml").read_text().splitlines()
        if "image: apache/kafka:" in line
    )
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    container = subprocess.check_output(
        [
            "docker",
            "run",
            "--rm",
            "-d",
            "--pull=never",
            "--memory=768m",
            "-p",
            f"127.0.0.1:{port}:9092",
            "-e",
            "KAFKA_HEAP_OPTS=-Xms128m -Xmx320m",
            "-e",
            "KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://localhost:9093",
            "-e",
            f"KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:{port}",
            "-e",
            "KAFKA_NODE_ID=1",
            "-e",
            "KAFKA_PROCESS_ROLES=broker,controller",
            "-e",
            "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
            "-e",
            "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
            "-e",
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT",
            "-e",
            "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
            image,
        ],
        text=True,
    ).strip()
    try:
        for _ in range(45):
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=1):
                    break
            except OSError:
                time.sleep(1)
        yield port
    finally:
        subprocess.run(["docker", "stop", "-t", "8", container], check=True)


def command(mode, port, root):
    env = dict(os.environ, SPARK_LOCAL_IP="127.0.0.1")
    if mode in {"flink", "flink_stateful"}:
        python = Path("artifacts/conda/envs/edep-flink/bin/python").absolute()
        env["PATH"] = str(python.parent) + os.pathsep + env["PATH"]
        return [str(python), "pipelines/jobs/flink/benchmark.py", str(port), str(root)], env
    if mode not in {"rtm", "microbatch", "spark_stateful"}:
        raise ValueError("Motor desconocido")
    base = (ROOT / "pyspark-4.3.0").resolve()
    python = str(Path("artifacts/conda/envs/edep-spark/bin/python").absolute())
    env.update(
        SPARK_HOME=str(base / "deps"),
        PYSPARK_PYTHON=python,
        PYSPARK_DRIVER_PYTHON=python,
        PYTHONPATH=os.pathsep.join(str(p) for p in sorted((base / "lib").glob("*.zip"))),
    )
    jars = ",".join(str(p.resolve()) for p in sorted((ROOT / "jars").glob("*.jar")))
    return [
        str(base / "deps/bin/spark-submit"),
        "--master",
        "local[2]",
        "--driver-memory",
        "640m",
        "--jars",
        jars,
        "pipelines/jobs/spark/benchmark.py",
        str(port),
        mode,
        str(root),
    ], env


def percentile(values, p):
    return sorted(values)[math.ceil(len(values) * p) - 1]


def corpus(n):
    return [
        dict(
            event_id=str(i), currency="USD" if i % 8 == 0 else "PEN", cents=500 + (i * 139) % 100000
        )
        for i in range(n)
    ]


def trial(root, proc, producer, consumer, sample, index):
    stateful = "_stateful-" in root.name
    start = 1767225600000 + index * 60000
    run = str(index)
    expected = {
        x["event_id"]: dict(
            run=run, event_id=x["event_id"], scaled=x["cents"] * 2, currency=x["currency"]
        )
        for x in sample
    }
    if stateful:
        expected = {}
        for row in sample:
            c = row["currency"]
            item = expected.setdefault(
                c, dict(run=run, event_id=c, currency=c, start_ms=start, count=0, total=0)
            )
            item["count"] += 1
            item["total"] += row["cents"]
    sent, ack, received = {}, {}, {}
    errors = []
    first_before_commit = None
    physical = 0

    def observe(timeout):
        nonlocal physical, first_before_commit
        msg = consumer.poll(timeout)
        if msg is None:
            return
        if msg.error():
            raise RuntimeError(str(msg.error()))
        now = time.time_ns()
        result = json.loads(msg.value())
        if result["run"] != run:
            return
        identity = result["event_id"]
        if stateful and result["count"] < expected[identity]["count"]:
            return
        if result != expected[identity]:
            raise ValueError("Diferencia con el oráculo")
        if first_before_commit is None:
            first_before_commit = (
                not any((root / "checkpoint").rglob("_metadata"))
                if root.name.startswith("flink")
                else not (root / "checkpoint/commits/0").exists()
            )
        physical += 1
        received.setdefault(identity, now)

    for i, row in enumerate(sample):
        identity = row["event_id"]

        def confirmed(error, msg, key=identity):
            if error:
                errors.append(error.code())
            else:
                ack.setdefault(key, time.time_ns())

        sent[identity] = time.time_ns()
        for _ in range(2 if i % 20 == 0 else 1):
            producer.produce(
                INPUT,
                key=identity,
                value=json.dumps(dict(row, run=run, virtual_ms=start + (i * 733) % 15000)),
                on_delivery=confirmed,
            )
        producer.poll(0)
        observe(0.004 if i < len(sample) // 2 else 0)
    if producer.flush(15) or errors:
        raise RuntimeError("Kafka sin ACK")
    until = time.monotonic() + 70
    while received.keys() != expected.keys():
        if proc.poll() is not None or time.monotonic() > until:
            raise RuntimeError(f"Salida incompleta {len(received)}/{len(expected)}")
        observe(0.02)
    while True:
        previous = physical
        observe(0.25)
        if physical == previous:
            break
    if received.keys() != expected.keys() or ack.keys() != sent.keys():
        raise ValueError("Cobertura de Kafka incompleta")
    latencies = [(received[k] - sent[k]) / 1e6 for k in expected] if not stateful else []
    (root / f"utc-{index}.json").write_text(
        json.dumps(dict(sent_ns=sent, ack_ns=ack, received_ns=received))
    )
    n = len(expected)
    if stateful:
        return dict(
            phase=["cold", "warm", "steady"][index],
            windows=n,
            unique=len(sent),
            totals=expected,
            final_update_ms=(max(received.values()) - min(sent.values())) / 1e6,
        )
    return dict(
        phase=["cold", "warm", "steady"][index],
        unique=n,
        physical=physical,
        duplicates=physical - n,
        first_before_commit=first_before_commit,
        p50_ms=percentile(latencies, 0.5),
        p95_ms=percentile(latencies, 0.95),
        p99_ms=percentile(latencies, 0.99) if n >= 1000 else None,
        unique_per_second=n * 1e9 / (max(received.values()) - min(sent.values())),
    )


def run(mode):
    from confluent_kafka import Consumer, Producer, TopicPartition
    from confluent_kafka.admin import AdminClient, NewTopic

    if mode not in {"rtm", "microbatch", "flink", "spark_stateful", "flink_stateful"}:
        raise ValueError("Motor desconocido")
    prepare()
    root = REPORTS / (mode + "-" + uuid4().hex)
    root.mkdir(parents=True)
    print("Informe", root, flush=True)
    sample = corpus(120)
    with broker() as port:
        config = {"bootstrap.servers": f"127.0.0.1:{port}"}
        admin = AdminClient(config)
        for result in admin.create_topics(
            [NewTopic(t, 1, 1) for t in (INPUT, OUTPUT)], request_timeout=40
        ).values():
            result.result()
        consumer = Consumer(
            {**config, "group.id": root.name, "enable.auto.commit": False, "fetch.wait.max.ms": 5}
        )
        consumer.assign([TopicPartition(OUTPUT, 0, 0)])
        producer = Producer({**config, "linger.ms": 1, "enable.idempotence": True})
        cmd, env = command(mode, port, root)
        with (root / "engine.log").open("w") as log:
            proc = subprocess.Popen(cmd, env=env, stdout=log, stderr=subprocess.STDOUT)
            try:
                deadline = time.monotonic() + 85
                while not (root / "ready").exists():
                    if proc.poll() is not None or time.monotonic() > deadline:
                        raise RuntimeError("El motor no arrancó")
                    time.sleep(0.1)
                rounds = [trial(root, proc, producer, consumer, sample, i) for i in range(3)]
                (root / "finish").touch()
                if proc.wait(timeout=60):
                    raise RuntimeError("El motor no confirmó su cierre")
                report = dict(
                    mode=mode,
                    sha256=hashlib.sha256(json.dumps(sample).encode()).hexdigest(),
                    trials=rounds,
                )
                print(json.dumps(report), flush=True)
                (root / "report.json").write_text(json.dumps(report))
                if mode == "rtm" and not rounds[0]["first_before_commit"]:
                    raise ValueError("RTM sin salida previa al checkpoint")
            finally:
                consumer.close()
                if proc.poll() is None:
                    proc.terminate()
                    proc.wait(timeout=30)
    return root


if __name__ == "__main__":
    modes = sys.argv[1:] or ["rtm", "microbatch", "flink", "spark_stateful", "flink_stateful"]
    reports = {mode: json.loads((run(mode) / "report.json").read_text()) for mode in modes}
    if len({r["sha256"] for r in reports.values()}) != 1:
        raise ValueError("Muestras divergentes")
    if {"spark_stateful", "flink_stateful"} <= reports.keys():
        for a, b in zip(
            reports["spark_stateful"]["trials"], reports["flink_stateful"]["trials"], strict=True
        ):
            if a["totals"] != b["totals"]:
                raise ValueError("Resultados de ventanas divergentes")
    key = uuid4()
    (REPORTS / ("comparison-" + key.hex + ".json")).write_text(json.dumps(reports, sort_keys=True))
    print("Comparación", str(key))
