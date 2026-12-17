"""Contrato común del cierre Bronze para Spark Streaming y Airflow P12."""

import os
from dataclasses import dataclass
from pathlib import Path

import yaml

REGISTRY = Path("/opt/edep/pipelines-config/processing_registry.yaml")


@dataclass(frozen=True)
class WindowPolicy:
    seconds: int
    records: int

    @classmethod
    def load(cls, path=REGISTRY):
        config = yaml.safe_load(path.read_text())["transport_window"]
        max_seconds, max_records = config["max_seconds"], config["max_records"]
        if type(max_seconds) is not int or not 60 <= max_seconds <= 1800:
            raise ValueError("Plazo de transporte inválido")
        if type(max_records) is not int or not 1 <= max_records <= 50000:
            raise ValueError("Volumen máximo de transporte inválido")
        seconds = int(os.environ.get("STREAM_WINDOW_SECONDS") or max_seconds)
        if not 60 <= seconds <= max_seconds:
            raise ValueError("Plazo de ensayo fuera de la política de transporte")
        return cls(seconds, max_records)

    def expire(self, db):
        return db.execute("SELECT control.expire_stream_windows(%s)", (self.seconds,)).fetchone()[0]
