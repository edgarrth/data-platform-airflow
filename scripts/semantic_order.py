"""Despacho autenticado de P28 y P29 con el entorno del cliente de Airflow."""

import json
import sys

import httpx

from scripts.demo import Airflow, exercise


def submit(conf):
    if conf and (
        set(conf) != {"action", "expected", "target", "reason"} or conf["action"] != "rollback"
    ):
        raise ValueError("Orden desconocida")
    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20) as client:
        api = Airflow(client)
        if not conf:
            exercise(api, ["semantic_model_build"], 900)
        return exercise(api, ["semantic_publication"], 900, conf=conf)


if __name__ == "__main__":
    print(json.dumps(submit(json.load(sys.stdin))))
