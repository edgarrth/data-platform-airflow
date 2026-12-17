"""Direcciones del proyecto local y reglas efímeras para las escuchas de WSL."""

import ipaddress
import json
import os
import re
import select
import shutil
import subprocess
import time
from contextlib import contextmanager
from uuid import uuid4

from scripts.host_process import defer_signals
from scripts.status import COMPOSE

HOST = [*COMPOSE, "-f", "infrastructure/compose.host.yaml"]
APPS = {
    "airflow-init",
    "airflow-worker",
    "airflow-scheduler",
    "airflow-dag-processor",
    "airflow-triggerer",
    "airflow-api-server",
    "source-api",
    "seed",
    "spark-streaming",
    "event-producer",
    "ready",
}
JOBS = {"platform-init", "polaris-init", "openmetadata-migrate"}


def inspect_services():
    services = json.loads(
        subprocess.check_output([*HOST, "config", "--format", "json"], timeout=30)
    )
    infra = services["services"].keys() - APPS
    if len(infra) != 25 or not infra >= JOBS:
        raise RuntimeError("Inventario de infraestructura host incompatible")
    for key in infra:
        service = services["services"][key]
        if set(service.get("depends_on", {})) - infra:
            raise ValueError("Dependencia de aplicación en " + key)
        for port in service.get("ports", []):
            if port.get("host_ip") != "127.0.0.1":
                raise ValueError("Puerto publicado fuera de loopback en " + key)
    return services


def addresses(services):
    result = {}
    keys = services["services"].keys() - APPS - JOBS
    ids = subprocess.check_output(
        [*HOST, "ps", "--status", "running", "--quiet"], text=True, timeout=20
    ).splitlines()
    if len(ids) != len(keys):
        raise RuntimeError("Deben ejecutarse sólo los 22 servicios de infraestructura")
    template = (
        '{{index .Config.Labels "com.docker.compose.service"}} {{json .NetworkSettings.Networks}}'
    )
    rows = subprocess.check_output(
        ["docker", "inspect", "--format", template, *ids], text=True, timeout=20
    )
    for row in rows.splitlines():
        name, raw = row.split(" ", 1)
        if name not in keys or name in result:
            raise ValueError("Servicio inesperado en la red local")
        networks = json.loads(raw)
        ips = {ipaddress.IPv4Address(net["IPAddress"]) for net in networks.values()}
        if not ips or any(not ip.is_private or ip.is_loopback for ip in ips):
            raise ValueError("Red de laboratorio no privada")
        result[name] = sorted(map(str, ips))
    return result


def rules(table, nodes):
    if not re.fullmatch("edep_[a-f0-9]{32}", table):
        raise ValueError("Identificador de tabla inválido")

    def allowed(*names):
        ips = {ipaddress.IPv4Address(ip) for name in names for ip in nodes[name]}
        if not ips or any(not ip.is_private or ip.is_loopback for ip in ips):
            raise ValueError("Red no autorizada")
        return ", ".join(map(str, sorted(ips)))

    return f"""table inet {table} {{
 chain ingress {{
  type filter hook input priority -20; policy accept;
  iifname "lo" tcp dport {{ 8000, 39001, 39002 }} accept
  ip saddr {{ {allowed("prometheus")} }} tcp dport 8000 accept
  ip saddr {{ {allowed("spark-master", "spark-worker-1", "spark-worker-2")} }} tcp dport {{ 39001, 39002 }} accept
  tcp dport {{ 8000, 39001, 39002 }} counter drop
 }}
}}
"""


def nft():
    tool = "/usr/sbin/nft"
    if os.geteuid() == 0:
        return [tool]
    if shutil.which("wsl.exe") and os.environ.get("WSL_DISTRO_NAME"):
        return [
            "wsl.exe",
            "--distribution",
            os.environ["WSL_DISTRO_NAME"],
            "--user",
            "root",
            "--exec",
            tool,
        ]
    return ["sudo", "-n", tool]


def listeners():
    listening = set()
    for version in ("tcp", "tcp6"):
        with open("/proc/net/" + version) as table:
            for row in list(table)[1:]:
                fields = row.split()
                port = int(fields[1].split(":")[-1], 16)
                if fields[3] == "0A" and port in {8000, 39001, 39002}:
                    listening.add(port)
    return listening


def snapshot(table):
    return parse_rules(
        subprocess.check_output([*nft(), "-j", "list", "table", "inet", table], timeout=15)
    )


def parse_rules(payload):
    seen = json.loads(payload)
    chains = [r["chain"] for r in seen["nftables"] if "chain" in r]
    actual = [r["rule"] for r in seen["nftables"] if "rule" in r]
    if len(chains) != 1 or (chains[0]["hook"], chains[0]["prio"], chains[0]["policy"]) != (
        "input",
        -20,
        "accept",
    ):
        raise RuntimeError("Cadena de entrada incorrecta")
    if len(actual) != 4 or not any("drop" in x for x in actual[-1]["expr"]):
        raise RuntimeError("Filtro de entrada incompleto")
    for row in actual:
        for expr in row["expr"]:
            if "counter" in expr:
                expr["counter"] = None
    return actual


# Sólo se recibe una señal de lectura. El nombre de tabla queda fijado al arrancar.
_READER = r"""
while IFS= read -r -t 120 request && [[ "$request" == check ]]; do
    /usr/sbin/nft -j list table inet "$1" || exit 1
    printf '\0'
done
"""


def read_rules(process, timeout=15):
    if process.poll() is not None:
        raise RuntimeError("Terminó el lector del filtro")
    process.stdin.write(b"check\n")
    process.stdin.flush()
    deadline = time.monotonic() + timeout
    data = bytearray()
    while len(data) < 65536:
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not select.select([process.stdout], [], [], remaining)[0]:
            raise TimeoutError("Sin respuesta del lector del filtro")
        chunk = os.read(process.stdout.fileno(), 4096)
        if not chunk:
            raise RuntimeError("Lectura incompleta del filtro")
        data.extend(chunk)
        if data.endswith(b"\0"):
            return parse_rules(data[:-1])
    raise ValueError("Respuesta excesiva del lector del filtro")


@contextmanager
def monitor(table):
    """En WSL se mantiene una sola sesión para consultar la tabla de este ensayo."""
    if not re.fullmatch("edep_[a-f0-9]{32}", table):
        raise ValueError("Identificador de tabla inválido")
    cmd = nft()
    if cmd[0] != "wsl.exe":
        yield lambda: snapshot(table)
        return
    args = [*cmd[:-1], "/usr/bin/bash", "-p", "-c", _READER, "edep-filter", table]
    with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as reader:
        try:
            yield lambda: read_rules(reader)
        finally:
            with defer_signals():
                reader.stdin.close()
                try:
                    reader.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    reader.kill()


def remove_table(table):
    if not re.fullmatch("edep_[a-f0-9]{32}", table):
        raise ValueError("Identificador de tabla inválido")
    for _ in range(50):
        if not listeners():
            break
        time.sleep(0.2)
    else:
        raise RuntimeError("Persisten escuchas. Se conserva el filtro " + table)
    subprocess.run([*nft(), "delete", "table", "inet", table], timeout=20, check=True)


def recover(marker):
    if marker.exists():
        table = marker.read_text()
        tables = subprocess.check_output([*nft(), "list", "tables"], timeout=20, text=True)
        if f"table inet {table}" in tables.splitlines():
            remove_table(table)
        marker.unlink()


@contextmanager
def restrict(nodes, marker=None):
    table = "edep_" + uuid4().hex
    body = rules(table, nodes)
    cmd = nft()
    if listeners():
        raise RuntimeError("Hay puertos del laboratorio ocupados")
    subprocess.run([*cmd, "-c", "-f", "-"], input=body, text=True, check=True, timeout=20)
    created = False
    try:
        with defer_signals():
            if marker:
                with marker.open("x") as out:
                    out.write(table)
            subprocess.run([*cmd, "-f", "-"], input=body, text=True, check=True, timeout=20)
            created = True
        snapshot(table)
        yield table
    finally:
        with defer_signals():
            if created:
                remove_table(table)
                if marker:
                    marker.unlink(missing_ok=True)
