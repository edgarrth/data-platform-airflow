"""Distingue la ejecución de ready del estado actual de cada servicio."""

import argparse
import json
import subprocess
from datetime import datetime

from scripts.evidence import ROOT, record

INIT = {"airflow-init", "platform-init", "polaris-init", "openmetadata-migrate", "seed", "ready"}
COMPOSE = ["docker", "compose", "--env-file", ".env", "-f", "infrastructure/compose.yaml"]


def inspect():
    def command(*args):
        return subprocess.check_output([*COMPOSE, *args], cwd=ROOT, text=True)

    services = set(command("config", "--services").splitlines())
    rows = [
        json.loads(line)
        for line in command("ps", "--all", "--format", "json").splitlines()
        if line.strip()
    ]
    live = {r["Service"]: r for r in rows}
    if (
        len(services) != 36
        or not services >= INIT
        or set(live) != services
        or len(rows) != len(services)
    ):
        raise RuntimeError(f"Inventario distinto de 30+6. Faltan {sorted(services - live.keys())}")
    for name, row in live.items():
        if name in INIT:
            if row["State"] != "exited" or row["ExitCode"] != 0:
                raise RuntimeError("Inicialización incompleta en " + name)
        elif row["State"] != "running" or row["Health"] not in ("", "healthy"):
            raise RuntimeError(f"Servicio no disponible {name} {row['State']} {row['Health']}")
    result = json.loads((ROOT / "artifacts/reports/startup/ready.json").read_text())
    starts = subprocess.check_output(
        ["docker", "inspect", "--format", "{{.State.StartedAt}}", *(row["ID"] for row in rows)],
        text=True,
    ).splitlines()
    started = max(map(datetime.fromisoformat, starts))
    if result["status"] != "PASS" or datetime.fromisoformat(result["observed_at"]) < started:
        raise RuntimeError("El reporte no corresponde al último arranque")
    return {
        **result,
        "initializers": sorted(INIT),
        "running": sorted(services - INIT),
        "started_at": started.isoformat(),
    }


def inspect_host():
    from scripts.host_network import addresses, inspect_services
    from scripts.host_process import identity
    from scripts.host_runtime import ALWAYS, STATE

    nodes = addresses(inspect_services())
    report = json.loads((STATE / "running.json").read_text())
    if set(report["pids"]) != ALWAYS:
        raise RuntimeError("Aplicaciones locales incompletas")
    for key, data in report["pids"].items():
        if not data["start"] or identity(data["pid"]) != data["start"]:
            raise RuntimeError("Aplicación detenida " + key)
    ready = ROOT / "artifacts/reports/startup/ready.json"
    if ready.stat().st_mtime < (STATE / "supervisor.pid").stat().st_mtime:
        raise RuntimeError("El informe ready pertenece a una ejecución anterior")
    data = json.loads(ready.read_text())
    if data["status"] != "PASS":
        raise RuntimeError("Inicialización host incompleta")
    return {**data, "initializers": sorted(INIT), "running": sorted(nodes.keys() | ALWAYS)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--routes", action="store_true")
    parser.add_argument("--mode", choices=("host", "compose"), default="compose")
    args = parser.parse_args()
    data = inspect_host() if args.mode == "host" else inspect()
    if args.routes:
        for name, port in data["routes"].items():
            print(f"{name:20} http://127.0.0.1:{port}")
    else:
        print("30 servicios en ejecución y 6 inicializadores finalizados con código 0")
        print("Evidencia", record("startup", data).relative_to(ROOT))


if __name__ == "__main__":
    main()
