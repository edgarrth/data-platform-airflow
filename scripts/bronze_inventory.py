"""Audita las rutas registradas sin exponer cuerpos de eventos ni datos personales."""

import json
import re
import subprocess
from collections import Counter
from datetime import date
from uuid import UUID

from pe.axiz.pipelines.jobs.python.bronze_paths import (
    BATCH_ROOTS,
    HISTORY_ROOTS,
    check_manifest,
    check_stream_key,
    stream_key,
)

from scripts.status import COMPOSE

QUERY = """
BEGIN READ ONLY;
SELECT json_build_object('kind','batch','dataset',p.dataset,'key',target_ref,'batch',batch_id,
 'attempt',b.attempt_id,'mode',h.mode,'digest',encode(p.manifest_sha256,'hex'))
 FROM control.data_publication p LEFT JOIN control.data_batch b USING(batch_id, dataset)
 LEFT JOIN control.poll_history h USING(batch_id)
 WHERE target_type='BRONZE' AND p.status='COMMITTED';
SELECT json_build_object('kind','history','dataset',step,'key',manifest#>>'{object,key}',
 'digest',manifest#>>'{object,sha256}','total',(manifest->>'count')::bigint)
 FROM ml_control.dataset WHERE step IN ('P06','P07');
SELECT json_build_object('kind','stream','dataset',topic,'key',manifest,'generation',generation,
 'digest',encode(digest,'hex'),'total',count(*))
 FROM control.stream_delivery GROUP BY topic,manifest,generation,digest;
COMMIT;
"""


def layout(row):
    dataset, key = row["dataset"], row["key"]
    if row["kind"] == "stream":
        generation, digest = row["generation"], bytes.fromhex(row["digest"])
        check_stream_key(key, generation, dataset, digest)
        return "current" if key == stream_key(generation, dataset, digest) else "legacy"
    if row["kind"] == "history":
        digest = row["digest"]
        if not re.fullmatch("[0-9a-f]{64}", digest):
            raise ValueError("Huella histórica inválida")
        suffix = f"/{digest}/raw.json.gz"
        if key == HISTORY_ROOTS[dataset] + suffix:
            return "current"
        if key == "reference/risk/" + dataset + suffix:
            return "legacy"
    if row["kind"] == "batch" and key.startswith("s3://bronze/"):
        key = key.removeprefix("s3://bronze/")
        batch = str(UUID(row["batch"]))
        attempt = str(UUID(str(row["attempt"])))
        if dataset in ("authorizations", "disputes"):
            check_manifest(
                dict(dataset=dataset, mode=row["mode"], batch_id=batch, attempt_id=attempt), key
            )
            return "legacy" if key.startswith("documents/") else "current"
        root = BATCH_ROOTS[dataset]
        leaf = r"[0-9a-f]{32}/manifest[.]json"
        if dataset == "customer_fx":
            if not re.fullmatch("[0-9a-f]{64}", row["digest"]):
                raise ValueError("Huella de manifiesto inválida")
            leaf = "manifest-" + row["digest"] + "[.]json"
        match = re.fullmatch(
            rf"{root}/business_date=([0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}})/batch_id={batch}/attempt_id={attempt}/{leaf}",
            key,
        )
        if match:
            date.fromisoformat(match[1])
            return "current"
    raise ValueError("Ruta Bronze inesperada para " + dataset)


def inventory():
    rows = subprocess.check_output(
        [
            *COMPOSE,
            "exec",
            "-T",
            "postgres-platform",
            "psql",
            "-U",
            "ingest",
            "-d",
            "platform_control",
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            QUERY,
        ],
        text=True,
        timeout=60,
    )
    results = {}
    for line in rows.splitlines():
        row = json.loads(line)
        counts = results.setdefault(row["kind"], {}).setdefault(row["dataset"], Counter())
        counts[layout(row)] += row.get("total", 1)
    if not results.get("stream"):
        raise ValueError("Inventario de entregas vacío")
    return results


if __name__ == "__main__":
    print(json.dumps(inventory()))
