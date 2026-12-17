"""Procesos locales en Fedora WSL con rutas privadas por proceso y red nativa del host."""

import argparse
import fcntl
import ipaddress
import json
import os
import signal
import subprocess
import sys
import time
from contextlib import ExitStack
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.request import ProxyHandler, build_opener

from scripts.evidence import ROOT
from scripts.host_env import java_home, java_version
from scripts.host_network import (
    APPS,
    addresses,
    inspect_services,
    listeners,
    monitor,
    recover,
    restrict,
    snapshot,
)
from scripts.host_process import SIGNALS, defer_signals, identity, shutdown, spawn

STATE = ROOT / "artifacts/host"
BUILD = Path(os.environ.get("EDEP_BUILD_ROOT", ROOT)) / "artifacts"
ENVS = BUILD / "conda/envs"
LOCAL = {"source-api", "airflow-api-server", "airflow-worker"}
ALWAYS = APPS - {"seed", "ready", "airflow-init"}
CHECKS = {
    "source-api": "8000/health/live",
    "airflow-api-server": "8080/api/v2/monitor/health",
    "openmetadata-server": "8585/healthcheck",
}
AIRFLOW_POLICY = "pe.axiz.data_engineering.operations.notifiers"


def verify_airflow_policy():
    python = ENVS / "edep-airflow/bin/python"
    script = (
        "from importlib.metadata import entry_points; "
        "print('\\n'.join(e.value for e in entry_points(group='airflow.policy') "
        "if e.name == 'edep_operations'))"
    )
    values = subprocess.check_output([python, "-I", "-c", script], text=True, timeout=15)
    if values.splitlines() != [AIRFLOW_POLICY]:
        raise RuntimeError("Falta la política local de Airflow. Ejecutar make host-env.")


def directory(path):
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    return path


def prepare(nodes):
    directory(STATE)
    for key in ("airflow", "tmp", "checkpoints", "flink-log"):
        directory(STATE / key)
    lines = ["127.0.0.1 localhost " + " ".join(sorted(LOCAL)), "::1 localhost"]
    if nodes:
        gateway = ipaddress.IPv4Address(
            subprocess.check_output(
                [
                    "docker",
                    "network",
                    "inspect",
                    "bridge",
                    "--format",
                    "{{(index .IPAM.Config 0).Gateway}}",
                ],
                timeout=10,
                text=True,
            ).strip()
        )
        if not gateway.is_private or gateway.is_loopback:
            raise RuntimeError("host-gateway fuera del laboratorio")
        lines.append(f"{gateway} host.docker.internal")
    lines.extend(f"{ips[0]} {key}" for key, ips in sorted(nodes.items()))
    (STATE / "hosts").write_text("\n".join(lines) + "\n")


def command(config, name, override=None):
    if name not in APPS:
        raise ValueError("Aplicación local desconocida")
    spec = config["services"][name]
    suite = (
        "airflow"
        if name.startswith("airflow-")
        else "spark"
        if name == "spark-streaming"
        else "python"
    )
    prefix = ENVS / ("edep-" + suite)
    java = java_home()
    paths = [
        ROOT,
        ROOT / "pipelines/src",
        ROOT / "simulators/src",
        ROOT / "platform/data-engineering-sdk/src",
    ]
    env = {
        **spec.get("environment", {}),
        "PATH": f"{prefix}/bin:{java}/bin:/usr/bin:/bin",
        "LANG": "C.UTF-8",
        "HOME": "/tmp",
        "PYTHONNOUSERSITE": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONPATH": os.pathsep.join(map(str, paths)),
        "JAVA_HOME": str(java),
        "EDEP_KAFKA": "127.0.0.1:19092",
        "NO_PROXY": "*",
    }
    base = [
        "bwrap",
        "--die-with-parent",
        "--unshare-pid",
        "--ro-bind",
        "/",
        "/",
        "--dev",
        "/dev",
        "--proc",
        "/proc",
        "--tmpfs",
        "/home",
        "--tmpfs",
        "/root",
        "--tmpfs",
        "/run",
        "--tmpfs",
        "/opt",
        "--tmpfs",
        "/var/lib",
        "--ro-bind",
        str(STATE / "hosts"),
        "/etc/hosts",
    ]

    def mount(source, target, write=False):
        base.extend(
            ["--bind" if write else "--ro-bind", str(Path(source).resolve(strict=True)), target]
        )

    # El árbol temporal de G6 puede estar bajo /tmp. Mantenerlo visible al montar tmp privado.
    mount(STATE / "tmp", "/tmp", True)
    for tree in (ROOT, BUILD, java):
        if tree != ROOT and tree.is_relative_to(ROOT):
            continue
        if any(tree.is_relative_to(prefix) for prefix in ("/home", "/root", "/tmp", "/opt")):
            mount(tree, str(tree))
    for entry in spec.get("secrets", []):
        mount(
            config["secrets"][entry["source"]]["file"], "/run/secrets/" + Path(entry["target"]).name
        )
    for entry in spec.get("volumes", []):
        if entry["type"] == "bind":
            target = entry["target"]
            if name == "ready":
                env["EDEP_READY_ROOT"] = "/run/edep"
                target = "/run/edep" + target
            mount(entry["source"], target, not entry.get("read_only"))
    if suite == "airflow":
        mount(STATE / "airflow", "/opt/airflow", True)
        mount(ROOT / "pipelines/dags", "/opt/airflow/dags")
        mount(ROOT / "infrastructure/config", "/opt/edep/config")
        mount(ROOT / "pipelines/config", "/opt/edep/pipelines-config")
        mount(ROOT / "infrastructure/init", "/opt/edep/init")
        env.update(
            AIRFLOW_HOME="/opt/airflow",
            AIRFLOW_CONFIG="/opt/edep/config/airflow/airflow.cfg",
            AIRFLOW__API__HOST="127.0.0.1",
            AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK="false",
            AIRFLOW__LOGGING__WORKER_LOG_SERVER_PORT="0",
            AIRFLOW__LOGGING__TRIGGER_LOG_SERVER_PORT="0",
            AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://127.0.0.1:8080/execution/",
        )
        args = ["bash", "/opt/edep/init/airflow.sh", *spec["command"]]
        if name == "airflow-api-server":
            args.extend(["--host", "127.0.0.1"])
        if name in {"airflow-worker", "airflow-triggerer"}:
            args.append("--skip-serve-logs")
        if name == "airflow-worker":
            spark = ENVS / "edep-spark"
            flink = ENVS / "edep-flink"
            mount(spark / "lib/python3.12/site-packages/pyspark", "/opt/spark")
            mount(flink, "/opt/flink-client")
            dist = flink / "lib/python3.12/site-packages/pyflink"
            for child in dist.iterdir():
                if child.name not in ("lib", "log"):
                    mount(child, "/opt/flink/" + child.name)
            for jar in (dist / "lib").glob("*.jar"):
                mount(jar, "/opt/flink/lib/" + jar.name)
            mount(java, "/opt/java/openjdk")
            mount(STATE / "flink-log", "/opt/flink/log", True)
            for pattern in ("flink-sql-connector-*.jar", "zstd-jni-*.jar"):
                (jar,) = (BUILD / "jars").glob(pattern)
                mount(jar, "/opt/flink/lib/" + jar.name)
            for pattern, key in (
                ("iceberg-spark-runtime-*", "spark"),
                ("iceberg-aws-bundle-*", "aws"),
            ):
                (jar,) = (BUILD / "jars").glob(pattern)
                mount(jar, "/opt/edep/iceberg-" + key + ".jar")
            for pattern in ("openlineage-spark_*.jar", "kafka-clients-*.jar"):
                (jar,) = (BUILD / "jars").glob(pattern)
                mount(jar, "/opt/edep/lineage/" + jar.name)
            for pattern in ("delta-*.jar", "hadoop-aws-*.jar", "bundle-*.jar"):
                for jar in (BUILD / "jars").glob(pattern):
                    mount(jar, "/opt/edep/delta/" + jar.name)
            for key in ("lab-deps", "ml-deps"):
                mount(BUILD / key, "/opt/edep/" + key)
            mount(BUILD / "duckdb", "/opt/edep/extensions")
            mount(ROOT / "pipelines/jobs", "/opt/edep/jobs")
            mount(ROOT / "pipelines/quality", "/opt/edep/quality")
            mount(ROOT / "ml", "/opt/edep/ml")
            env.update(
                SPARK_HOME="/opt/spark",
                EDEP_DRIVER_HOST="host.docker.internal",
                PYSPARK_DRIVER_PYTHON=str(spark / "bin/python"),
                EDEP_DRIVER_PATH=env["PYTHONPATH"],
            )
            env["PYTHONPATH"] += ":" + str(BUILD / "duckdb-deps")
    elif name == "source-api":
        env["SOURCE_API_BIND_HOST"] = "0.0.0.0"
        env["SOURCE_API_METRICS_ADVERTISED_URL"] = "http://source-api:8000/metrics"
        args = ["python", "-m", "pe.axiz.simulators.api.app"]
    elif name == "spark-streaming":
        mount(STATE / "checkpoints", "/var/lib/spark/checkpoints", True)
        mount(ROOT / "infrastructure/init/streaming.py", "/opt/edep/streaming.py")
        mount(ROOT / "pipelines/config", "/opt/edep/pipelines-config")
        jars = sorted(
            [
                *(BUILD / "jars").glob("spark-*-kafka*.jar"),
                *(BUILD / "jars").glob("kafka-clients*.jar"),
                *(BUILD / "jars").glob("commons-pool*.jar"),
            ]
        )
        if len(jars) != 4:
            raise RuntimeError("Faltan dependencias de Kafka")
        env.update(PYSPARK_DRIVER_PYTHON=str(prefix / "bin/python"), SPARK_LOCAL_IP="127.0.0.1")
        args = [
            "spark-submit",
            "--master",
            "local[1]",
            "--driver-memory",
            "640m",
            "--conf",
            "spark.ui.enabled=false",
            "--conf",
            "spark.sql.shuffle.partitions=1",
            "--conf",
            "spark.redaction.regex=(?i)secret|password|token|access[.]?key|jaas",
            "--jars",
            ",".join(map(str, jars)),
            "/opt/edep/streaming.py",
        ]
    else:
        args = ["python", "-m", *spec["command"]]
    base.extend(["--tmpfs", str(ROOT / ".secrets"), "--ro-bind", "/dev/null", str(ROOT / ".env")])
    return [*base, "--chdir", str(ROOT), "--", *(override or args)], env


def run(config, nodes):
    op = build_opener(ProxyHandler({}))
    children = {}
    with ExitStack() as cleanup:
        table = cleanup.enter_context(restrict(nodes, STATE / "filter"))
        original = snapshot(table)
        current_rules = cleanup.enter_context(monitor(table))
        if current_rules() != original:
            raise RuntimeError("Filtro inconsistente al iniciar host")
        checked = time.monotonic()
        processes = []
        cleanup.callback(shutdown, processes)

        def closing():
            for sig in SIGNALS:
                signal.signal(sig, signal.SIG_IGN)

        cleanup.callback(closing)

        def start(name, once=False):
            print(name, "arrancando", flush=True)
            args, env = command(config, name)
            log = cleanup.enter_context((STATE / (name + ".log")).open("wb"))
            with defer_signals():
                child = spawn(args, env, log)
                processes.append(child)
            if once:
                deadline = time.monotonic() + 1500
                while child.poll() is None:
                    alive()
                    if time.monotonic() >= deadline:
                        raise TimeoutError(name)
                    time.sleep(1)
                if child.returncode:
                    print(name, "terminado", child.returncode, flush=True)
                    raise RuntimeError("Falló " + name)
            else:
                children[name] = child
            print(name, "completado" if once else "iniciado", flush=True)

        def alive():
            nonlocal checked
            if time.monotonic() - checked > 20:
                for attempt in range(2):
                    try:
                        different = current_rules() != original or nodes != addresses(config)
                        break
                    except subprocess.TimeoutExpired:
                        if attempt:
                            raise
                if different:
                    raise RuntimeError("Cambió la red o el filtro de laboratorio")
                checked = time.monotonic()
            for key, child in children.items():
                if (exit_code := child.poll()) is not None:
                    print(key, "terminado", exit_code, flush=True)
                    raise RuntimeError("Proceso terminado " + key)

        def wait(key):
            for _ in range(150):
                alive()
                try:
                    with op.open("http://127.0.0.1:" + CHECKS[key], timeout=5) as resp:
                        if resp.status == 200:
                            return
                except OSError:
                    pass
                time.sleep(2)
            raise TimeoutError(key)

        for name in ("streaming", "producer"):
            (STATE / f"tmp/{name}.live").unlink(missing_ok=True)
        start("source-api")
        wait("source-api")
        start("seed", True)
        start("event-producer")
        start("spark-streaming")
        start("airflow-init", True)
        for key in (
            "airflow-api-server",
            "airflow-scheduler",
            "airflow-triggerer",
            "airflow-dag-processor",
        ):
            start(key)
        wait("airflow-api-server")
        start("airflow-worker")
        wait("openmetadata-server")
        for _ in range(120):
            alive()
            if (STATE / "tmp/streaming.live").is_file() and " ready." in (
                STATE / "airflow-worker.log"
            ).read_text(errors="replace"):
                break
            time.sleep(3)
        else:
            raise TimeoutError("Streaming o worker no preparado")
        start("ready", True)
        alive()
        report = STATE / "running.json"
        report.write_text(
            json.dumps(
                dict(
                    firewall=table,
                    pids={k: dict(pid=p.pid, start=identity(p.pid)) for k, p in children.items()},
                )
            )
        )
        cleanup.callback(report.unlink, missing_ok=True)
        while True:
            alive()
            time.sleep(2)


def main():
    if not hasattr(os, "pidfd_open") or not hasattr(signal, "pidfd_send_signal"):
        runtime = BUILD.parent / ".venv-platform/bin/python"
        if runtime == Path(sys.executable) or not runtime.exists():
            raise RuntimeError("El supervisor necesita Python con soporte de pidfd en Linux")
        os.execv(runtime, [str(runtime), "-m", "scripts.host_runtime", *sys.argv[1:]])
    parser = argparse.ArgumentParser()
    parser.add_argument("--stop", action="store_true")
    parser.add_argument("--probe", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    directory(STATE)
    with (STATE / "supervisor.lock").open("a") as lock:
        supervise(lock, args)


def exclusive(lock):
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    return True


def signal_owner(pid):
    data = json.loads(pid.read_text())
    handle = os.pidfd_open(data["pid"])
    try:
        if (
            not data["start"]
            or identity(data["pid"]) != data["start"]
            or Path(f"/proc/{data['pid']}/cwd").resolve() != ROOT
            or b"scripts.host_runtime"
            not in Path(f"/proc/{data['pid']}/cmdline").read_bytes().split(b"\0")
        ):
            raise RuntimeError("Supervisor ajeno al proyecto")
        signal.pidfd_send_signal(handle, signal.SIGTERM)
    finally:
        os.close(handle)


def supervise(lock, args):
    pid = STATE / "supervisor.pid"
    if not exclusive(lock):
        if not args.stop:
            raise RuntimeError("Ya hay un supervisor en el proyecto")
        sent = False
        for _ in range(180):
            if exclusive(lock):
                break
            if not sent and pid.exists():
                try:
                    signal_owner(pid)
                    sent = True
                except (FileNotFoundError, ProcessLookupError):
                    pass
            time.sleep(1)
        else:
            raise TimeoutError("El supervisor aún está activo")
    if pid.is_file():
        try:
            owner = json.loads(pid.read_text())
            if owner.get("start") and identity(owner["pid"]) == owner["start"]:
                raise RuntimeError("Hay un supervisor activo sin bloqueo")
        except (json.JSONDecodeError, KeyError, TypeError, AttributeError):
            pass
        pid.unlink()
    (STATE / "running.json").unlink(missing_ok=True)
    if args.stop:
        recover(STATE / "filter")
        if (STATE / "filter").exists() or listeners():
            raise RuntimeError("No se ha confirmado la limpieza de host")
        return
    java_version()
    verify_airflow_policy()
    config = inspect_services()
    if args.probe:
        prepare({})
        for key in sorted(APPS):
            check = "import pe.axiz.pipelines;from pathlib import Path;assert len(list(Path('/run/secrets').iterdir()))>0;"
            if key.startswith("airflow"):
                check += "import airflow,celery;import airflow.providers.fab;"
            elif key == "source-api":
                check += "from pe.axiz.simulators.api.app import create_app;create_app();"
            else:
                check += (
                    "import infrastructure.init."
                    + {
                        "ready": "ready",
                        "event-producer": "producer",
                        "seed": "seed",
                        "spark-streaming": "streaming",
                    }[key]
                    + ";"
                )
            cmd, env = command(config, key, ["python", "-c", check + "print('OK " + key + "')"])
            subprocess.run(cmd, env=env, timeout=30, check=True)
            if key == "airflow-worker":
                # El proceso de Spark usa su propio Python, incluso al salir de Celery.
                driver = [
                    env["PYSPARK_DRIVER_PYTHON"],
                    "-c",
                    "from pe.axiz.pipelines.jobs.spark import settlement_inputs, projection; "
                    "print('OK spark-driver')",
                ]
                cmd, env = command(config, key, driver)
                env["PYTHONPATH"] = env["EDEP_DRIVER_PATH"]
                subprocess.run(cmd, env=env, timeout=30, check=True)
        return
    recover(STATE / "filter")
    nodes = addresses(config)
    prepare(nodes)
    with NamedTemporaryFile(dir=STATE, mode="w") as file:
        json.dump(dict(pid=os.getpid(), start=identity(os.getpid())), file)
        file.flush()
        os.link(file.name, pid)

    def finish(*_):
        for sig in SIGNALS:
            signal.signal(sig, signal.SIG_IGN)
        raise SystemExit(0)

    for sig in SIGNALS:
        signal.signal(sig, finish)
    try:
        run(config, nodes)
    finally:
        pid.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
