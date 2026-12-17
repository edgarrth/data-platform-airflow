"""Cliente autenticado de lectura para reconciliar estados de Airflow."""

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import httpx

API = "http://airflow-api-server:8080"


@contextmanager
def reader() -> Iterator[httpx.Client]:
    with httpx.Client(base_url=API, trust_env=False, timeout=8) as api:
        auth = api.post(
            "/auth/token",
            json={
                "username": "observer",
                "password": Path("/run/secrets/airflow_observer").read_text().strip(),
            },
        ).raise_for_status()
        api.headers["Authorization"] = "Bearer " + auth.json()["access_token"]
        yield api
