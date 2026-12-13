"""Comprueba que el servicio inspeccionado corresponde a la modalidad elegida."""

import argparse
import subprocess

import httpx

from scripts.status import COMPOSE, inspect


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", required=True, choices=["compose", "host"])
    mode = parser.parse_args().mode
    if mode == "compose":
        inventory = inspect()
        print(
            len(inventory["running"]),
            "servicios",
            len(inventory["initializers"]),
            "inicializadores",
        )
    else:
        services = subprocess.check_output(
            [
                *COMPOSE,
                "-f",
                "infrastructure/compose.host.yaml",
                "ps",
                "--services",
                "--status",
                "running",
            ],
            text=True,
        ).splitlines()
        if any(
            s.startswith("airflow-") or s in {"source-api", "event-producer", "spark-streaming"}
            for s in services
        ):
            raise SystemExit(
                "BLOCKED · Una instancia en contenedores ocupa los servicios de la modalidad host"
            )
        if not {
            "postgres-platform",
            "postgres-airflow",
            "postgres-source",
            "kafka",
            "openmetadata-server",
            "grafana",
            "flink-taskmanager",
        } <= set(services):
            raise SystemExit("BLOCKED · Infraestructura de host incompleta")
    with httpx.Client(timeout=15, trust_env=False) as api:
        health = api.get("http://127.0.0.1:8080/api/v2/monitor/health").raise_for_status().json()
        for process in ("metadatabase", "scheduler", "dag_processor", "triggerer"):
            if health.get(process, {}).get("status") != "healthy":
                raise SystemExit("Fallo de salud en " + process)
        jobs = api.get("http://127.0.0.1:8081/jobs/overview").raise_for_status().json()["jobs"]
        for key in ("payment_correlation_live", "fraud_risk_live"):
            current = [
                j for j in jobs if j["name"].startswith(key + "-g") and j["state"] == "RUNNING"
            ]
            if len(current) != 1:
                raise SystemExit("Generación de Flink no disponible o duplicada en " + key)
        up = (
            api.get("http://127.0.0.1:9090/api/v1/query", params={"query": "up"})
            .raise_for_status()
            .json()["data"]["result"]
        )
        if len(up) < 5 or any(row["value"][1] != "1" for row in up):
            raise SystemExit("Fuentes de Prometheus incompletas")
    print("Sondas de Airflow, Flink y Prometheus correctas", mode)


if __name__ == "__main__":
    main()
