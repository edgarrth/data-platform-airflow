"""Registro idempotente de conectores sólo después del commit del seed."""

import json
import time
from pathlib import Path

import requests

BASE = "http://kafka-connect:8083"
SPECS = Path(__file__).resolve().parents[1] / "config/cdc"


def configure():
    plugins = {p["class"] for p in requests.get(BASE + "/connector-plugins", timeout=10).json()}
    for source in ("postgresql", "mongodb"):
        config = json.loads((SPECS / (source + ".json")).read_text())
        if config["connector.class"] not in plugins:
            raise RuntimeError("Plugin no registrado para " + source)
        url = BASE + "/connectors/edep-" + source
        current = requests.get(url + "/config", timeout=10)
        if current.status_code == 404:
            response = requests.put(url + "/config", json=config, timeout=45)
            if response.status_code not in (200, 201):
                raise RuntimeError(
                    f"Configuración rechazada para {source} HTTP {response.status_code}"
                )
        else:
            current.raise_for_status()
            actual = current.json()
            actual.pop("name", None)
            if actual != config:
                raise ValueError("Deriva de configuración de " + source)
        deadline = time.monotonic() + 100
        while time.monotonic() < deadline:
            response = requests.get(url + "/status", timeout=10)
            if response.ok:
                status = response.json()
                states = [s["state"] for s in [status["connector"], *status["tasks"]]]
                if states == ["RUNNING", "RUNNING"]:
                    print("Conector y tarea activos", source)
                    break
                if "FAILED" in states:
                    raise RuntimeError("Conector fallido " + source)
            time.sleep(2)
        else:
            raise TimeoutError(source)


if __name__ == "__main__":
    configure()
