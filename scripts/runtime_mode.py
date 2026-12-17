"""Comprueba que el servicio inspeccionado corresponde a la modalidad elegida."""

import argparse
import time

import httpx

from infrastructure.init.prometheus import TARGETS
from scripts.status import inspect, inspect_host


def probe(api):
    health = api.get("http://127.0.0.1:8080/api/v2/monitor/health").raise_for_status().json()
    for process in ("metadatabase", "scheduler", "dag_processor", "triggerer"):
        if health.get(process, {}).get("status") != "healthy":
            return "AIRFLOW_" + process.upper()
    jobs = api.get("http://127.0.0.1:8081/jobs/overview").raise_for_status().json()["jobs"]
    for key in ("payment_correlation_live", "fraud_risk_live"):
        current = [j for j in jobs if j["name"].startswith(key + "-g") and j["state"] == "RUNNING"]
        if len(current) != 1:
            return "FLINK_" + key.upper()
    targets = (
        api.get("http://127.0.0.1:9090/api/v1/targets")
        .raise_for_status()
        .json()["data"]["activeTargets"]
    )
    if (
        len(targets) != len(TARGETS)
        or {
            (row["labels"]["job"], row["labels"]["instance"])
            for row in targets
            if row["health"] == "up" and not row["lastError"]
        }
        != TARGETS
    ):
        return "PROMETHEUS_TARGETS"
    return "PASS"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", required=True, choices=["compose", "host"])
    mode = parser.parse_args().mode
    inventory = inspect_host() if mode == "host" else inspect()
    print(len(inventory["running"]), "servicios", len(inventory["initializers"]), "inicializadores")
    deadline = time.monotonic() + 75
    with httpx.Client(timeout=15, trust_env=False) as api:
        while True:
            try:
                status = probe(api)
            except (httpx.TransportError, httpx.HTTPStatusError):
                status = "HTTP_UNAVAILABLE"
            if status == "PASS":
                print("Sondas de Airflow, Flink y Prometheus correctas", mode)
                return
            if time.monotonic() >= deadline:
                raise SystemExit("RuntimeProbe: " + status)
            time.sleep(3)


if __name__ == "__main__":
    main()
