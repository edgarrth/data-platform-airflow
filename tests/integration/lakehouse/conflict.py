"""FT-18. Intentar un commit obsoleto contra una tabla exclusiva del ensayo P21."""

import hashlib
import json
import sys
from uuid import UUID, uuid5

import requests
from pe.axiz.pipelines.jobs.spark import readers, runtime


def check(experiment, stale):
    run = UUID(experiment)
    with runtime.control() as db:
        table, _ = readers.versions(db, run)
    name = "payments_" + uuid5(run, "P21").hex
    if table["table"] != "lake.lab." + name or table["original"] == table["current"]:
        raise ValueError("Se requiere un experimento aislado con dos snapshots")
    headers = {"Polaris-Realm": "POLARIS", "Authorization": "Bearer " + readers.token("client")}
    url = readers.URL + "/v1/edep/namespaces/lab/tables/" + name

    def read():
        response = requests.get(url, headers=headers, timeout=15)
        response.raise_for_status()
        payload = response.json()
        metadata = payload["metadata"]
        ids = {s["snapshot-id"] for s in metadata["snapshots"]}
        if (
            not {table["original"], table["current"]} <= ids
            or "edep.stale" in metadata["properties"]
        ):
            raise ValueError("Historia de snapshots incompleta o commit obsoleto visible")
        return dict(
            uuid=metadata["table-uuid"],
            location=payload["metadata-location"],
            snapshot=metadata["current-snapshot-id"],
            table=name,
            digest=hashlib.sha256(json.dumps(metadata, sort_keys=True).encode()).hexdigest(),
        )

    before = read()
    if not stale:
        return before
    response = requests.post(
        url,
        headers=headers,
        timeout=20,
        json={
            "identifier": {"namespace": ["lab"], "name": name},
            "requirements": [
                {"type": "assert-table-uuid", "uuid": before["uuid"]},
                {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": table["original"]},
            ],
            "updates": [{"action": "set-properties", "updates": {"edep.stale": "true"}}],
        },
    )
    result = dict(
        restored=before, after=read(), status=response.status_code, stale=table["original"]
    )
    try:
        sys.path.insert(0, "/opt/edep/lab-deps")
        credentials = runtime.config("lab_reader")
        keys = (
            credentials["login"],
            credentials["password"],
            credentials["extra"]["session_token"],
        )
        result["pyiceberg"] = readers.inspect(table, keys)
    except Exception as exc:
        result["pyiceberg"] = {"error": type(exc).__name__}
    return result
