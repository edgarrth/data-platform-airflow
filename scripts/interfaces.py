"""Ejemplos de lectura HTTP. Sólo genera el cuerpo de un disparo manual de Airflow."""

import json
import os
import re
import subprocess
from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import quote
from uuid import uuid4

from scripts.evidence import ROOT, record

AIRFLOW = "http://127.0.0.1:8080"
SOURCE = "http://127.0.0.1:8000"
EXAMPLE = ROOT / "infrastructure/requests/airflow"
PRIVATE = ROOT / ".secrets/platform"


def header(folder, name, token):
    if not re.fullmatch(r"[A-Za-z0-9._~+/-]+=*", token):
        raise ValueError("Formato de credencial inválido")
    path = folder / name
    with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as f:
        f.write("Authorization: Bearer " + token + "\n")
    return path


def get(auth, path):
    base = {"source": SOURCE, "observer": AIRFLOW}[auth.name]
    with auth.open("rb") as stream:
        output = subprocess.run(
            [
                "curl",
                "-q",
                "--noproxy",
                "*",
                "--proto",
                "=http",
                "--max-time",
                "15",
                "--fail",
                "--silent",
                "--header",
                "@-",
                base + path,
            ],
            stdin=stream,
            stdout=subprocess.PIPE,
            timeout=20,
            check=True,
        )
    return json.loads(output.stdout)


def request_body(seed, day):
    if not re.fullmatch("[0-9a-f]{64}", seed):
        raise ValueError("Identificador de semilla inválido")
    template = (EXAMPLE / "settlements-ingestion.template.json").read_text()
    body = json.loads(
        template.replace("{request_id}", uuid4().hex)
        .replace("{seed_id}", seed)
        .replace("{business_date}", date.fromisoformat(day).isoformat())
    )
    return body


def inspect(folder):
    import httpx

    with httpx.Client(trust_env=False, timeout=15) as api:
        ready = api.get(SOURCE + "/health/ready").raise_for_status().json()
        if ready["status"] != "READY" or api.get(SOURCE + "/v1/fx-rates").status_code != 401:
            raise ValueError("Estado o protección de REST incorrectos")
        source = header(folder, "source", (PRIVATE / "source/source_token").read_text().strip())
        page = get(source, "/v1/fx-rates?limit=2")
        if (
            page["seed_id"] != ready["seed_id"]
            or len(page["items"]) != 2
            or not page["next_cursor"]
            or any(
                not isinstance(row["rate"], str) or not Decimal(row["rate"]).is_finite()
                for row in page["items"]
            )
        ):
            raise ValueError("Respuesta FX incompleta")
        second = get(source, "/v1/fx-rates?limit=2&cursor=" + quote(page["next_cursor"], safe=""))
        if (
            second["seed_id"] != ready["seed_id"]
            or not second["items"]
            or {r["business_id"] for r in page["items"]}
            & {r["business_id"] for r in second["items"]}
        ):
            raise ValueError("Cursor inconsistente")
        password = (PRIVATE / "airflow/airflow_observer").read_text().strip()
        token = (
            api.post(AIRFLOW + "/auth/token", json=dict(username="observer", password=password))
            .raise_for_status()
            .json()["access_token"]
        )
        observer = header(folder, "observer", token)
        if (
            api.get(
                AIRFLOW + "/api/v2/variables", headers={"Authorization": "Bearer " + token}
            ).status_code
            != 403
        ):
            raise ValueError("Revisar los permisos de observer en Variables")
    runs = "/api/v2/dags/settlements_ingestion/dagRuns"
    listing = get(observer, runs + "?limit=10&order_by=-start_date")
    key = next(row["dag_run_id"] for row in listing["dag_runs"] if row["state"] == "success")
    route = runs + "/" + quote(key, safe="")
    if get(observer, route)["state"] != "success":
        raise ValueError("Cambió el estado del DagRun")
    counts = {
        name: get(observer, "/api/v2/" + name + "?limit=1")["total_entries"]
        for name in ("dags", "assets", "assets/events")
    }
    counts["tasks"] = get(observer, route + "/taskInstances?limit=1")["total_entries"]
    if counts["dags"] != 50 or min(counts.values()) < 1:
        raise ValueError("Inventario incompleto")
    body = request_body(ready["seed_id"], page["items"][0]["business_date"])
    (EXAMPLE / "settlements-ingestion.json").write_text(json.dumps(body, indent=2) + "\n")
    return dict(
        status="PASS",
        counts=counts,
        source_anonymous=401,
        variables_observer=403,
        seed_id=ready["seed_id"],
        checked_run=key,
    )


def main():
    with TemporaryDirectory() as private:
        result = inspect(Path(private))
    print(record("interfaces", result).relative_to(ROOT), result["counts"])


if __name__ == "__main__":
    main()
