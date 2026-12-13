"""Arranque desde cero de Compose sin reutilizar volúmenes ni identidad del laboratorio."""

import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from scripts.evidence import ROOT
from scripts.status import COMPOSE
from scripts.verify_candidate import unpack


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


def run(work, project, evidence):
    def invoke(cmd, timeout=120):
        return subprocess.check_output(
            cmd, env=env, cwd=work, text=True, timeout=timeout, stderr=subprocess.PIPE
        )

    env = {
        **os.environ,
        "COMPOSE_PROJECT_NAME": project,
        "PYTHONPATH": os.pathsep.join(
            str(work / p) for p in ("platform/data-engineering-sdk/src", "pipelines/src")
        ),
    }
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
    dc = [*COMPOSE, "-p", project]
    config = json.loads(invoke([*dc, "config", "--format", "json"]))
    validate_project(config, project, work)
    for kind in ("volume", "network"):
        if invoke(
            ["docker", kind, "ls", "--format", "{{.Name}}", "--filter", "name=^" + project + "_"]
        ).strip():
            raise RuntimeError("Ya existe un recurso del ensayo")
    ready = work / "artifacts/reports/startup/ready.json"
    with (
        (work / "runtime.log").open("wb") as log,
        subprocess.Popen(
            [*dc, "up", "--no-build"], cwd=work, env=env, stdout=log, stderr=subprocess.STDOUT
        ) as stack,
    ):
        try:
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
                if not ready.is_file() or not any(
                    r["Service"] == "ready" and r["State"] == "exited" for r in rows
                ):
                    continue
                data = json.loads(invoke([sys.executable, "-m", "scripts.bronze_inventory"]))
                if any("legacy" in counts for group in data.values() for counts in group.values()):
                    raise RuntimeError("Se detectaron rutas heredadas en un arranque limpio")
                if risk_delivered(
                    data["stream"], json.loads(ready.read_text())["seed"]["payments"]
                ):
                    (evidence / "bronze.json").write_text(json.dumps(data, indent=2) + "\n")
                    break
            for python, script, args in (
                (sys.executable, "status", []),
                (platform, "runtime_mode", ["--mode", "compose"]),
                (platform, "runtime_graph", []),
                (platform, "implementation_report", []),
                (sys.executable, "preflight", ["--mode", "compose"]),
            ):
                print(invoke([python, "-m", "scripts." + script, *args], 240).strip(), flush=True)
            shutil.copytree(work / "artifacts/evidence", evidence / "checks")
            shutil.copy2(ready, evidence / "ready.json")
        except BaseException:
            for line in (work / "runtime.log").read_text(errors="replace").splitlines()[-5000:]:
                if not any(
                    x in line
                    for x in (
                        "exited with code",
                        "Error:",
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
                    print(line[:180], flush=True)
            raise
        finally:
            invoke([*dc, "down", "--volumes", "--timeout", "30"], 300)
            stack.wait(timeout=90)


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


def main():
    project = "edep-test-" + uuid4().hex[:16]
    folder = ROOT / "artifacts/evidence/G6" / project
    folder.mkdir(parents=True, mode=0o700)
    path = ROOT / "artifacts/release/edep-airflow-poc-0.1.0-candidate.zip"
    result = dict(status="FAILED", project=project, scope="isolated-compose-startup")
    start = time.monotonic()
    print(folder.relative_to(ROOT), flush=True)
    try:
        with TemporaryDirectory(prefix=project + "-") as private:
            work = Path(private)
            result["candidate"] = unpack(path, work)
            run(work, project, folder)
        result["status"] = "PASS"
    finally:
        result["elapsed_seconds"] = round(time.monotonic() - start, 2)
        (folder / "startup.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
