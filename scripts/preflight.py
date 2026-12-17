"""Inspección local de recursos y disponibilidad de Docker sin alterar el host."""

import argparse
import json
import os
import platform
import shutil
import subprocess
from pathlib import Path

from scripts.evidence import ROOT, record
from scripts.host_env import java_version

GIB = 1024**3


def read_value(path: str) -> str:
    """Admite hosts sin controladores cgroup v2."""
    try:
        return Path(path).read_text().strip()
    except OSError:
        return ""


def resources() -> dict[str, int | float | str]:
    """Mide el límite visible desde el proceso, que puede diferir del daemon."""
    total = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
    limit = read_value("/sys/fs/cgroup/memory.max")
    cpus = float(len(os.sched_getaffinity(0)))
    quota = read_value("/sys/fs/cgroup/cpu.max").split()
    if len(quota) == 2 and quota[0].isdigit() and int(quota[1]) > 0:
        cpus = min(cpus, int(quota[0]) / int(quota[1]))
    return {
        "architecture": platform.machine(),
        "kernel": platform.release(),
        "os": platform.freedesktop_os_release().get("PRETTY_NAME", platform.system()),
        "cpu_limit": cpus,
        "memory_gib": round(min(total, int(limit) if limit.isdigit() else total) / GIB, 3),
        "disk_free_gib": round(shutil.disk_usage(ROOT).free / GIB, 2),
        "vm_max_map_count": read_value("/proc/sys/vm/max_map_count"),
        "python": platform.python_version(),
    }


def query(*args: str) -> str | None:
    """Limita la espera. Las salidas de error pueden contener rutas o endpoints privados."""
    try:
        run = subprocess.run(args, timeout=15, check=True, capture_output=True, text=True)
    except (OSError, subprocess.SubprocessError):
        return None
    return run.stdout.strip()


def inspect(mode: str) -> dict[str, object]:
    """Comprueba el entorno anterior al despliegue sin aprobar la integración."""
    host = resources()
    issues: list[str] = []
    warnings: list[str] = []
    checks = {
        "docker_client": query("docker", "--version"),
        "compose": query("docker", "compose", "version", "--short"),
    }
    if not checks["compose"]:
        issues.append("Instalar o habilitar Docker Compose con el comando docker compose.")
    if not query("getent", "hosts", "pypi.org"):
        warnings.append(
            "Sin resolución local de pypi.org. Para el build preparar un repositorio accesible o el bundle sin conexión."
        )
    daemon = query("docker", "info", "--format", "{{.ServerVersion}} {{.NCPU}} {{.MemTotal}}")
    if not daemon:
        issues.append("Docker Engine inaccesible. Verificar la integración WSL y docker info.")
    else:
        version, cores, ram = daemon.split()
        host.update(
            engine_version=version,
            engine_cpus=int(cores),
            engine_memory_gib=round(int(ram) / GIB, 3),
        )
    if mode == "host":
        checks["conda"] = query("conda", "--version")
        if not checks["conda"]:
            issues.append("El modo host requiere Conda en PATH.")
        checks["bubblewrap"] = query("bwrap", "--version")
        checks["nft"] = query("/usr/sbin/nft", "--version")
        if not checks["bubblewrap"] or not checks["nft"]:
            issues.append("Se requieren Bubblewrap y nftables para el aislamiento del modo host.")
        try:
            checks["java"] = java_version()
        except (OSError, ValueError, subprocess.SubprocessError):
            issues.append("Definir JAVA_HOME con el JDK 17 de Spark antes de iniciar el modo host.")
    if float(host.get("engine_memory_gib", host["memory_gib"])) < 22.5:
        warnings.append(
            "RAM inferior a la estimación inicial de 22,5 GiB más margen. Revisar WSL y medir el conjunto."
        )
    if float(host.get("engine_cpus", host["cpu_limit"])) < 8:
        warnings.append("Menos de 8 CPU disponibles para el ensayo inicial.")
    if float(host["disk_free_gib"]) < 100:
        warnings.append("Menos de 100 GiB libres en el volumen de trabajo.")
    if str(ROOT).startswith("/mnt/"):
        warnings.append("Revisar que los volúmenes de datos residan en el filesystem Linux.")
    compose = ROOT / "infrastructure/compose.yaml"
    if not compose.is_file():
        issues.append("Falta la composición integral infrastructure/compose.yaml.")
    else:
        args = ["docker", "compose"]
        if (ROOT / ".env").is_file():
            args.extend(["--env-file", str(ROOT / ".env")])
        args.extend(["-f", str(compose)])
        if mode == "host":
            args.extend(["-f", str(ROOT / "infrastructure/compose.host.yaml")])
        config = query(*args, "config", "--format", "json")
        if not config:
            issues.append("Revisar docker compose config y la configuración local.")
        else:
            services = json.loads(config)["services"]
            if len(services) != 36 or any("profiles" in item for item in services.values()):
                issues.append("Se requieren 30 servicios y 6 inicializadores sin perfiles.")
    return {
        "scope": "preflight",
        "mode": mode,
        "host": host,
        "tools": checks,
        "status": "BLOCKED" if issues else "PASS",
        "blockers": issues,
        "warnings": warnings,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("compose", "host"), required=True)
    report = inspect(parser.parse_args().mode)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    print("Evidencia", record("preflight", report).relative_to(ROOT))
    return 0 if report["status"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
