"""Arranque desde cero de Compose sin reutilizar volúmenes ni identidad del laboratorio."""

import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from scripts import mongo_checks, reporting_checks, risk_trial, startup_diagnostics
from scripts.evidence import ROOT
from scripts.financial_trial import run as financial_run
from scripts.host_network import APPS, HOST, JOBS, listeners, recover
from scripts.host_process import SIGNALS, defer_signals
from scripts.status import COMPOSE
from scripts.task_diagnostics import failures
from scripts.verify_candidate import unpack

SCALES = ("tiny", "small")
_handling_trial_signals = ContextVar("handling_trial_signals", default=False)


class TrialInterrupted(SystemExit):
    """Señal de parada recibida durante una prueba."""


class TrialFailed(RuntimeError):
    """Ensayo fallido con la ubicación de sus informes conservados."""

    def __init__(self, evidence, reason):
        self.evidence = evidence
        super().__init__(f"{reason}. Evidencia en {evidence.relative_to(ROOT)}")


@contextmanager
def trial_signals():
    if _handling_trial_signals.get():
        yield
        return

    def cancel(sig, frame):
        for value in SIGNALS:
            signal.signal(value, signal.SIG_IGN)
        raise TrialInterrupted(128 + sig)

    previous = {sig: signal.signal(sig, cancel) for sig in SIGNALS}
    scope = _handling_trial_signals.set(True)
    try:
        yield
    finally:
        _handling_trial_signals.reset(scope)
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def stop_supervisor(supervisor, work, evidence):
    if supervisor.poll() is None:
        supervisor.terminate()
    try:
        status = supervisor.wait(timeout=180)
    except subprocess.TimeoutExpired:
        supervisor.kill()
        status = supervisor.wait(timeout=15)
    marker = work / "artifacts/host/filter"
    if marker.exists():
        retained = evidence / "filter"
        shutil.copyfile(marker, retained)
        recover(retained)
        marker.unlink(missing_ok=True)
    if status:
        raise RuntimeError("Fallo en procesos o limpieza de host")


def validate_project(config, project, work):
    if config["name"] != project or len(config["services"]) != 36:
        raise ValueError("Proyecto o inventario divergente")
    for section in ("networks", "volumes"):
        for obj in config[section].values():
            if obj.get("external") or not obj["name"].startswith(project + "_"):
                raise ValueError("Recurso compartido con otro proyecto")
    for item in config["secrets"].values():
        if not Path(item["file"]).resolve().is_relative_to(work):
            raise ValueError("Credencial fuera del proyecto de prueba")
    for service in config["services"].values():
        for volume in service.get("volumes", []):
            if (
                volume["type"] == "bind"
                and not volume.get("read_only")
                and not Path(volume["source"]).resolve().is_relative_to(work)
            ):
                raise ValueError("Montaje de escritura ajeno a la prueba")


def infra_ready(rows, services):
    live = {row["Service"]: row for row in rows}
    return live.keys() == services and all(
        (r["State"] == "exited" and r["ExitCode"] == 0)
        if name in JOBS
        else r["State"] == "running" and r["Health"] in ("", "healthy")
        for name, r in live.items()
    )


def cleanup_trial(stack, dc, project, invoke):
    if not re.fullmatch(r"edep-test-[0-9a-f]{16}", project) or dc[-2:] != ["-p", project]:
        raise ValueError("Identidad de proyecto ajena al ensayo")
    if stack.poll() is None:
        stack.terminate()
        try:
            stack.wait(timeout=100)
        except subprocess.TimeoutExpired:
            stack.kill()
            stack.wait(timeout=10)
    for attempt in range(2):
        try:
            invoke([*dc, "down", "--volumes", "--timeout", "30"], 300)
            break
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            if attempt:
                raise
    for resource in ("container", "network", "volume"):
        args = [
            "docker",
            resource,
            "ls",
            "-q",
            "--filter",
            "label=com.docker.compose.project=" + project,
        ]
        if resource == "container":
            args.append("-a")
        if invoke(args).strip():
            raise RuntimeError("Quedaron recursos de prueba en " + project + ": " + resource)


def verify_coordinated_backup(work, project, evidence, platform, invoke):
    path = work / "artifacts" / "coordinated-backup"
    invoke([platform, "-m", "scripts.coordinated_backup", "--test-project", project], 2400)
    output = invoke(
        [platform, "-m", "scripts.volume_backup", "backup", "--quiesce", "--path", str(path)],
        7200,
    )
    report = work / output.splitlines()[0]
    captured = json.loads(report.read_text())
    if len(captured["resumed_jobs"]) != 2 or any(
        not row.get("restored") for row in captured["resumed_jobs"]
    ):
        raise ValueError("El respaldo debe comprobar los dos trabajos reanudados")
    shutil.copyfile(report, evidence / "coordinated-volume-backup.json")
    output = invoke([platform, "-m", "scripts.volume_backup", "verify", "--path", str(path)], 3600)
    shutil.copyfile(work / output.strip(), evidence / "volume-restore.json")


def verify_seed(ready, platform, scale, invoke):
    expected = json.loads(
        invoke(
            [
                platform,
                "-c",
                "import json,sys; from pe.axiz.simulators.generator.baseline import Baseline;"
                "print(json.dumps(Baseline(scale=sys.argv[1]).counts))",
                scale,
            ]
        )
    )
    seed = json.loads(ready.read_text())["seed"]
    if any(seed.get(name) != count for name, count in expected.items()):
        raise ValueError("El seed no corresponde a la escala solicitada")


def run(
    work,
    project,
    evidence,
    mode="compose",
    *,
    ingestion=False,
    financial=False,
    quality=False,
    coordinated_backup=False,
    mesh=False,
    capacity=False,
    extended=False,
    scale="tiny",
):
    if scale not in SCALES:
        raise ValueError("Escala desconocida")
    if financial and not ingestion:
        raise ValueError("El recorrido financiero requiere ingesta")
    if (quality or mesh or capacity or extended) and not financial:
        raise ValueError("El escenario requiere una publicación financiera")
    if mesh and capacity:
        raise ValueError("La carga sostenida usa los calendarios de referencia")
    if mode not in ("compose", "host"):
        raise ValueError("Modalidad desconocida")
    if coordinated_backup and mode != "compose":
        raise ValueError("El ensayo automático de copia coordinada usa Compose")
    if not re.fullmatch("edep-test-[0-9a-f]{16}", project):
        raise ValueError("Proyecto no temporal")
    if (ROOT / "artifacts/host/supervisor.pid").exists() or listeners():
        raise RuntimeError("Hay aplicaciones de desarrollo activas o puertos en uso")
    host = mode == "host"
    mesh_failures = []

    def invoke(cmd, timeout=120, *, stdin=None):
        return subprocess.check_output(
            cmd, env=env, cwd=work, text=True, timeout=timeout, stderr=subprocess.PIPE, input=stdin
        )

    def mesh_scenario(module, timeout, *args):
        try:
            report = (
                work / invoke([platform, "-m", "scripts." + module, *args], timeout).strip()
            ).resolve()
            if not report.is_relative_to(work / "artifacts/evidence/G0"):
                raise ValueError("Evidencia de escenario fuera del proyecto")
            shutil.copy2(report, evidence / report.name)
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            mesh_failures.append(module)
            (evidence / (module.replace("_", "-") + ".failure.json")).write_text(
                json.dumps(
                    dict(status="FAILED", project=project, mode=mode, error=type(exc).__name__)
                )
                + "\n"
            )
            print(project, module, type(exc).__name__, flush=True)

    env = {
        **os.environ,
        "COMPOSE_PROJECT_NAME": project,
        "DATA_SCALE": scale,
        "DEMO_SCHEDULES": "true" if mesh else "false",
        "EDEP_BUILD_ROOT": str(ROOT),
        "PYTHONPATH": os.pathsep.join(
            str(work / p)
            for p in ("platform/data-engineering-sdk/src", "pipelines/src", "simulators/src")
        ),
    }
    if mesh:
        env["SFTP_ROUTE_POLICY"] = "event"
        # P08 consume cuatro respuestas en el primer intento y una al recuperarse.
        env["SOURCE_FAULTS"] = json.dumps({"customers": [429] * 5})
    if capacity:
        env["STREAM_WINDOW_SECONDS"] = ""
    platform = ROOT / ".venv-platform/bin/python"
    if subprocess.check_output(
        [*COMPOSE, "ps", "--status", "running", "--services"], cwd=ROOT, text=True
    ).strip():
        raise RuntimeError("El entorno de desarrollo debe estar detenido")
    if invoke(
        ["docker", "ps", "-aq", "--filter", "label=com.docker.compose.project=" + project]
    ).strip():
        raise RuntimeError("El proyecto temporal ya existe")
    (work / "artifacts/reports/startup").mkdir(parents=True)
    invoke([platform, "-m", "scripts.bootstrap"])
    dc = [*(HOST if host else COMPOSE), "-p", project]
    config = json.loads(invoke([*dc, "config", "--format", "json"]))
    validate_project(config, project, work)
    if any(s.get("profiles") for s in config["services"].values()):
        raise ValueError("No se permiten perfiles de Compose")
    services = config["services"].keys() - APPS if host else set()
    if host:
        invoke([sys.executable, "-m", "scripts.host_runtime", "--probe"], 300)
    for kind in ("volume", "network"):
        if invoke(
            ["docker", kind, "ls", "--format", "{{.Name}}", "--filter", "name=^" + project + "_"]
        ).strip():
            raise RuntimeError("Ya existe un recurso del ensayo")
    ready = work / "artifacts/reports/startup/ready.json"
    supervisor = None
    stack = None
    with (
        (work / "runtime.log").open("wb") as log,
        (work / "supervisor.log").open("wb") as supervisor_log,
    ):
        try:
            with defer_signals():
                stack = subprocess.Popen(
                    [*dc, "up", "--no-build", *sorted(services)],
                    cwd=work,
                    env=env,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                )
            deadline = time.monotonic() + 1200
            while True:
                if time.monotonic() >= deadline or stack.poll() is not None:
                    raise RuntimeError("Arranque incompleto")
                time.sleep(8)
                rows = [
                    json.loads(row)
                    for row in invoke([*dc, "ps", "--all", "--format", "json"], 60).splitlines()
                ]
                failed = [r["Service"] for r in rows if r["State"] == "exited" and r["ExitCode"]]
                print(
                    project,
                    "running",
                    sum(r["State"] == "running" for r in rows),
                    "failed",
                    failed,
                    flush=True,
                )
                if failed:
                    raise RuntimeError("Inicialización fallida en " + str(failed))
                if host:
                    if supervisor is None and infra_ready(rows, services):
                        with defer_signals():
                            supervisor = subprocess.Popen(
                                [sys.executable, "-u", "-m", "scripts.host_runtime"],
                                cwd=work,
                                env=env,
                                start_new_session=True,
                                stdout=supervisor_log,
                                stderr=subprocess.STDOUT,
                            )
                    if supervisor is not None and supervisor.poll() is not None:
                        raise RuntimeError("El supervisor host terminó antes de ready")
                    if not ready.is_file() or not (work / "artifacts/host/running.json").exists():
                        continue
                elif not ready.is_file() or not any(
                    r["Service"] == "ready" and r["State"] == "exited" for r in rows
                ):
                    continue
                data = json.loads(invoke([sys.executable, "-m", "scripts.bronze_inventory"]))
                if any("legacy" in counts for group in data.values() for counts in group.values()):
                    raise RuntimeError("Se detectaron rutas heredadas en un arranque limpio")
                if risk_delivered(
                    data["stream"], json.loads(ready.read_text())["seed"]["payments"]
                ):
                    break
            if host:
                print(invoke([platform, "-m", "scripts.host_spark"], 200).strip(), flush=True)
            if host and supervisor.poll() is not None:
                raise RuntimeError("El supervisor se detuvo al verificar Spark")
            verify_seed(ready, platform, scale, invoke)
            if financial:
                print(
                    invoke([platform, "-m", "scripts.demo", "--observe-sftp-throughout"]).strip(),
                    flush=True,
                )
                baseline = reporting_checks.inspect(work, dc, invoke)
                (evidence / "reporting.json").write_text(json.dumps(baseline, indent=2) + "\n")
                try:
                    mongo = mongo_checks.inspect(dc, invoke, platform, mode, project)
                except (ValueError, OSError, subprocess.SubprocessError) as exc:
                    mongo = {"error": type(exc).__name__}
                    print(project, "AT-179", mongo["error"], flush=True)
                (evidence / "mongo.json").write_text(json.dumps(mongo, indent=2) + "\n")
            if ingestion and not mesh:
                for extra in (
                    [],
                    ["--risk-history", "master_data_ingestion", "disputes_ingestion"],
                ):
                    print(
                        invoke(
                            [platform, "-u", "-m", "scripts.demo", "--timeout", "1200", *extra],
                            1500,
                        ),
                        flush=True,
                    )
                data = json.loads(invoke([sys.executable, "-m", "scripts.bronze_inventory"]))
                for group, minimum in (("batch", 7), ("history", 2), ("stream", 12)):
                    if len(data.get(group, {})) < minimum or any(
                        c.get("legacy") or not c.get("current") for c in data[group].values()
                    ):
                        raise RuntimeError("Cobertura Bronze incompleta en " + group)
                if financial:
                    try:
                        result = invoke([platform, "-m", "scripts.master_checks"], 90)
                        print(result.strip(), flush=True)
                    except (ValueError, OSError, subprocess.SubprocessError) as exc:
                        print(project, "Evidencia P06 incompleta", type(exc).__name__, flush=True)
            (evidence / "bronze.json").write_text(json.dumps(data, indent=2) + "\n")
            for python, script, args in (
                (sys.executable, "status", ["--mode", mode]),
                (platform, "runtime_mode", ["--mode", mode]),
                (platform, "provisioning", []),
                (platform, "runtime_graph", []),
                (platform, "implementation_report", []),
                (sys.executable, "preflight", ["--mode", mode]),
            ):
                print(invoke([python, "-m", "scripts." + script, *args], 240).strip(), flush=True)
            if coordinated_backup:
                print(project, "backup_restore", flush=True)
                try:
                    verify_coordinated_backup(work, project, evidence, platform, invoke)
                except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
                    if not extended:
                        raise
                    (evidence / "coordinated-backup.failure.json").write_text(
                        json.dumps(dict(status="FAILED", error=type(exc).__name__)) + "\n"
                    )
                    print(project, "backup_restore", type(exc).__name__, flush=True)
            if financial:
                financial_run(
                    mode, project, platform, invoke, evidence, dc, workspace=work, native=mesh
                )
                financial_ready = (
                    json.loads((evidence / "financial.json").read_text())["status"] == "PASS"
                )
                if not financial_ready and not extended:
                    raise ValueError("El ensayo no acreditó la publicación financiera")
                if mesh and financial_ready:
                    demo = json.loads((evidence / "mesh-demo.json").read_text())
                    if (
                        demo["dags"]["customer_fx_api_ingestion"]["rest_recovery"]["status"]
                        != "PASS"
                    ):
                        mesh_failures.append("rest_recovery")
                    data = json.loads(invoke([sys.executable, "-m", "scripts.bronze_inventory"]))
                    (evidence / "bronze.json").write_text(json.dumps(data, indent=2) + "\n")
                    mesh_scenario("broker_readback", 480, "--mode", mode)
                    mesh_scenario("native_backfill", 2600)
                    mesh_scenario("historical_trial", 9100)
                    mesh_scenario("sftp_late_trial", 1400, "--mode", mode)
                    mesh_scenario("sftp_gap_trial", 2100, "--mode", mode)
                    mesh_scenario("parallel_trial", 780)
                    mesh_scenario("retention_trial", 800)
                if quality:
                    if not financial_ready:
                        if not extended:
                            raise ValueError("La publicación financiera de referencia no pasó")
                    else:
                        try:
                            invoke(
                                [platform, "-u", "-m", "scripts.quality_trial", "--mode", mode],
                                28800,
                            )
                        except (OSError, subprocess.SubprocessError) as exc:
                            if not extended:
                                raise
                            print(project, "CRY-SFTP-01", type(exc).__name__, flush=True)
                        finally:
                            report = work / "artifacts/quality/demo-quality-six.json"
                            if report.is_file():
                                shutil.copy2(report, evidence / report.name)
                if financial_ready and (extended or not (quality or mesh)):
                    try:
                        if mesh:
                            invoke(
                                [
                                    platform,
                                    "-u",
                                    "-m",
                                    "scripts.demo",
                                    "--timeout",
                                    "1200",
                                    "--risk-history",
                                    "master_data_ingestion",
                                    "disputes_ingestion",
                                ],
                                1500,
                            )
                        risk_trial.run(platform, invoke, evidence, dc, mode, project)
                    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
                        if not extended:
                            raise
                        (evidence / "risk.json").write_text(
                            json.dumps(dict(status="FAILED", error=type(exc).__name__)) + "\n"
                        )
                        print(project, "risk_history", type(exc).__name__, flush=True)
                if extended or not (quality or mesh):
                    try:
                        formats = json.loads(
                            invoke(
                                [
                                    platform,
                                    "-m",
                                    "scripts.financial_trial",
                                    "--mode",
                                    mode,
                                    "--project",
                                    project,
                                    "--formats",
                                ],
                                7600,
                            )
                        )
                    except (ValueError, OSError, subprocess.SubprocessError) as exc:
                        formats = {"error": type(exc).__name__}
                    (evidence / "formats.json").write_text(json.dumps(formats, indent=2) + "\n")
                    try:
                        timeline = invoke([platform, "-m", "scripts.pool_usage"], 360).strip()
                        print(timeline, flush=True)
                    except (OSError, subprocess.SubprocessError) as exc:
                        if not extended:
                            raise
                        print(project, "pool_usage", type(exc).__name__, flush=True)
                if capacity and financial_ready:
                    print(project, "sustained_reference_load", flush=True)
                    mesh_scenario("sustained_trial", 4800, "--mode", mode)
                if host and supervisor.poll() is not None:
                    raise RuntimeError("El supervisor host terminó durante el recorrido financiero")
            if financial:
                baseline.update(reporting_checks.final_logs(work, dc, invoke, host))
                (evidence / "reporting.json").write_text(json.dumps(baseline, indent=2) + "\n")
            if mesh_failures and not (extended or capacity):
                raise RuntimeError("Escenarios de malla sin acreditar: " + ", ".join(mesh_failures))
            shutil.copytree(work / "artifacts/evidence", evidence / "checks")
            shutil.copy2(ready, evidence / "ready.json")
        except BaseException as exc:
            try:
                diagnostic = dict(
                    exception=type(exc).__name__, traces=startup_diagnostics.inspect(work)
                )
                if isinstance(exc, subprocess.CalledProcessError) and exc.stderr:
                    diagnostic["subprocess_errors"] = sorted(
                        set(
                            re.findall(
                                r"(?m)^[\s|+]*(?:[a-z_][\w.]*\.)?([A-Z]\w{0,75}(?:Error|Exception|Unavailable|Privilege|Timeout)):",
                                exc.stderr,
                            )
                        )
                    )
                    if isinstance(exc.cmd, list) and "-m" in exc.cmd:
                        module = exc.cmd[exc.cmd.index("-m") + 1]
                        if re.fullmatch(r"scripts\.[a-z_]+", module):
                            diagnostic["subprocess"] = module
                    if probe := re.search(r"(?m)^RuntimeProbe: ([A-Z_]+)$", exc.stderr):
                        diagnostic["probe"] = probe[1]
                staged = evidence / ".startup-diagnostics.tmp"
                staged.write_text(json.dumps(diagnostic, indent=2) + "\n")
                staged.replace(evidence / "startup-diagnostics.json")
            except Exception:
                print("Traza de arranque no disponible", flush=True)
            try:
                if host:
                    failed = failures(work / "artifacts/host/airflow/logs")
                else:
                    script = (work / "scripts/task_diagnostics.py").read_text()
                    failed = json.loads(
                        invoke(
                            [*dc, "exec", "-T", "airflow-worker", "python", "-B", "-c", script], 30
                        )
                    )
                (evidence / "task-errors.json").write_text(json.dumps(failed, indent=2) + "\n")
            except (OSError, ValueError, subprocess.SubprocessError) as diagnostic:
                print("Diagnóstico de tareas sin recuperar", type(diagnostic).__name__, flush=True)
            if ready.is_file():
                shutil.copy2(ready, evidence / "partial-ready.json")
            if (work / "artifacts/evidence").exists():
                shutil.copytree(work / "artifacts/evidence", evidence / "partial-checks")
            lines = (work / "runtime.log").read_text(errors="replace").splitlines()[-5000:]
            if host:
                lines.extend(
                    (work / "supervisor.log").read_text(errors="replace").splitlines()[-40:]
                )
            if isinstance(exc, subprocess.CalledProcessError) and exc.stderr:
                lines.extend(exc.stderr.splitlines()[-12:])
            for path in (work / "artifacts/host").glob("*.log"):
                lines.extend(
                    path.name + " " + x for x in path.read_text(errors="replace").splitlines()[-30:]
                )
            for line in lines:
                if not any(
                    x in line
                    for x in (
                        "exited with code",
                        "Error:",
                        "TimeoutExpired:",
                        "scripts/host_",
                        "ERROR:",
                        "Caused by:",
                        "Reason: Could not read records",
                        "Exception:",
                        "ERROR ",
                        "failed to start",
                        "unhealthy",
                        "Permission denied",
                    )
                ):
                    continue
                if not any(
                    x in line.lower()
                    for x in ("password", "secret", "token", "credential", "authorization", "jaas")
                ):
                    print(
                        "Diagnóstico de servicio",
                        re.findall(
                            r"(?:[A-Za-z]+Error|[A-Za-z]+Exception|unhealthy|failed to start|Permission denied)\b",
                            line,
                        )[:2],
                        flush=True,
                    )
            raise
        finally:
            with defer_signals():
                try:
                    if supervisor is not None:
                        stop_supervisor(supervisor, work, evidence)
                finally:
                    if stack is not None:
                        cleanup_trial(stack, dc, project, invoke)


def risk_delivered(stream, payments):
    return payments > 0 and all(
        stream.get(topic, {}).get("current", 0) >= minimum
        for topic, minimum in (
            ("risk.velocity.v1", payments),
            ("risk.predictions.v1", payments),
            ("risk.correlations.v1", 1),
            ("risk.kpis.provisional.v1", 1),
        )
    )


@trial_signals()
def trial(
    mode,
    *,
    ingestion=False,
    financial=False,
    quality=False,
    coordinated_backup=False,
    mesh=False,
    capacity=False,
    extended=False,
    scale="tiny",
    candidate=None,
):
    project = "edep-test-" + uuid4().hex[:16]
    folder = ROOT / "artifacts/evidence/G6" / project
    folder.mkdir(parents=True, mode=0o700)
    path = candidate or ROOT / "artifacts/release/edep-airflow-poc-0.1.0-candidate.zip"
    result = dict(
        status="FAILED",
        project=project,
        scope=f"isolated-{mode}-startup",
        ingestion=ingestion,
        scale=scale,
    )
    start = time.monotonic()
    print(folder.relative_to(ROOT), flush=True)
    try:
        with TemporaryDirectory(prefix=project + "-") as private:
            work = Path(private)
            result["candidate"] = unpack(path, work)
            run(
                work,
                project,
                folder,
                mode,
                ingestion=ingestion,
                financial=financial,
                quality=quality,
                coordinated_backup=coordinated_backup,
                mesh=mesh,
                capacity=capacity,
                extended=extended,
                scale=scale,
            )
        result["status"] = "PASS"
        return folder
    except TrialInterrupted:
        result["status"] = "INTERRUPTED"
        raise
    except (
        OSError,
        ValueError,
        RuntimeError,
        KeyError,
        TypeError,
        subprocess.SubprocessError,
    ) as exc:
        result["reason"] = type(exc).__name__
        raise TrialFailed(folder, result["reason"]) from None
    finally:
        result["elapsed_seconds"] = round(time.monotonic() - start, 2)
        temporary = folder / "startup.tmp"
        temporary.write_text(json.dumps(result, indent=2) + "\n")
        temporary.replace(folder / "startup.json")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("host", "compose"), default="compose")
    parser.add_argument("--scale", choices=SCALES, default="tiny")
    parser.add_argument("--ingestion", action="store_true")
    parser.add_argument("--financial", action="store_true")
    parser.add_argument("--quality", action="store_true")
    parser.add_argument("--mesh", action="store_true")
    parser.add_argument("--capacity", action="store_true")
    parser.add_argument("--coordinated-backup", action="store_true")
    parser.add_argument("--candidate", type=Path)
    opts = parser.parse_args()
    trial(
        opts.mode,
        ingestion=opts.ingestion or opts.financial or opts.quality or opts.mesh or opts.capacity,
        financial=opts.financial or opts.quality or opts.mesh or opts.capacity,
        mesh=opts.mesh,
        capacity=opts.capacity,
        quality=opts.quality,
        coordinated_backup=opts.coordinated_backup,
        scale=opts.scale,
        candidate=opts.candidate,
    )
