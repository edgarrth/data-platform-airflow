"""Alta de plantillas editables. Los cambios realizados en la UI prevalecen."""

import hashlib
import json
import os
from pathlib import Path

import requests
from urllib3.util.retry import Retry

from infrastructure.init import alerts
from infrastructure.init.runtime import secret

BASE = "http://grafana:3000/api"
TEMPLATES = Path(__file__).resolve().parents[1] / "config/grafana/dashboards"
FOLDER = "edep-engineering"


def setup():
    with requests.Session() as api:
        api.mount(
            BASE,
            requests.adapters.HTTPAdapter(
                max_retries=Retry(
                    total=2,
                    backoff_factor=1,
                    allowed_methods={"GET"},
                    status_forcelist=(502, 503, 504),
                )
            ),
        )
        api.auth = ("admin", secret("grafana_admin"))

        def get(path, missing=False):
            r = api.get(BASE + path, timeout=(5, 30))
            if missing and r.status_code == 404:
                return None
            r.raise_for_status()
            return r.json()

        def post(path, body):
            api.post(
                BASE + path, json=body, headers={"X-Disable-Provenance": "true"}, timeout=15
            ).raise_for_status()

        for uid in ("edep-postgres-ops", "edep-prometheus"):
            if get("/datasources/uid/" + uid + "/health")["status"] != "OK":
                raise RuntimeError("Datasource inactiva " + uid)
        if not get("/folders/" + FOLDER, True):
            post("/folders", dict(uid=FOLDER, title="Data Engineering"))
        dashboards = []
        previous = json.loads((TEMPLATES / "previous.sha256").read_text())
        for file in sorted(TEMPLATES.glob("*.json")):
            path = "/dashboards/uid/" + file.stem
            existing = get(path, True)
            if existing:
                body = existing["dashboard"]
                config = {k: v for k, v in body.items() if k not in {"id", "version"}}
                checksum = hashlib.sha256(json.dumps(config, sort_keys=True).encode()).hexdigest()
                originals = previous.get(file.stem, [])
                if isinstance(originals, str):
                    originals = [originals]
                if checksum in originals and body["version"] == 1:
                    updated = dict(
                        json.loads(file.read_text()), id=body["id"], version=body["version"]
                    )
                    post(
                        "/dashboards/db", dict(dashboard=updated, folderUid=FOLDER, overwrite=False)
                    )
            else:
                post(
                    "/dashboards/db",
                    dict(dashboard=json.loads(file.read_text()), folderUid=FOLDER, overwrite=False),
                )
            current = get(path)
            if current["meta"]["folderUid"] != FOLDER or not current["dashboard"]["editable"]:
                raise RuntimeError("Ubicación o permisos incorrectos en " + file.stem)
            dashboards.append(file.stem)
        if len(dashboards) != 9:
            raise ValueError("Inventario de dashboards incompleto")
        contacts = "/v1/provisioning/contact-points"
        if not any(row["name"] == "edep-ops-email" for row in get(contacts)):
            post(
                contacts,
                dict(
                    uid="edep-ops-email",
                    name="edep-ops-email",
                    type="email",
                    settings={"addresses": os.environ["EDEP_ALERT_TO"]},
                    disableResolveMessage=False,
                ),
            )

        def put(path, body):
            api.put(
                BASE + path, json=body, headers={"X-Disable-Provenance": "true"}, timeout=15
            ).raise_for_status()

        alerts.provision(get, post, put)
        return dashboards
