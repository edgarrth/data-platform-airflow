"""Relee Bronze desde el registro sin confirmar, publicar ni reclamar ventanas."""

import json
from collections import Counter
from contextlib import closing

from pe.axiz.pipelines.jobs.python.ingestion import polling
from pe.axiz.pipelines.jobs.python.ml.datasets import fetch
from pe.axiz.pipelines.jobs.python.streaming.dispatch import records
from pe.axiz.pipelines.jobs.spark import runtime


def main():
    manifests, history, deliveries = Counter(), Counter(), Counter()
    with runtime.control() as db, closing(runtime.storage()) as s3:
        db.execute("SET default_transaction_read_only=on")
        for dataset, batch, uri, digest in db.execute(
            """SELECT dataset,batch_id,target_ref,manifest_sha256 FROM control.data_publication
               WHERE target_type='BRONZE' AND status='COMMITTED'"""
        ):
            if not uri.startswith("s3://bronze/") or ".." in uri:
                raise ValueError("Origen de manifiesto incorrecto")
            ref = dict(key=uri.removeprefix("s3://bronze/"), sha256=digest.hex())
            doc = json.loads(polling.read(s3, ref))
            if dataset in polling.TABLES:
                window = doc["window"]
                if window["dataset"] != dataset or window["batch_id"] != str(batch):
                    raise ValueError("Origen de extracción divergente")
                polling.verify(s3, window, ref)
            manifests[dataset] += 1
        for step, doc in db.execute(
            "SELECT step,manifest FROM ml_control.dataset WHERE step IN ('P06','P07')"
        ):
            fetch(s3, "bronze", doc["object"])
            history[step] += doc["count"]
        for key, topic, generation in db.execute(
            "SELECT window_id,dataset,generation FROM control.stream_window WHERE closed_at IS NOT NULL"
        ):
            item = dict(window_id=str(key), dataset=topic, generation=str(generation))
            deliveries[topic] += sum(1 for _ in records(db, s3, item))
    if not manifests or not deliveries:
        raise RuntimeError("Se requieren publicaciones y ventanas cerradas")
    print(json.dumps(dict(manifests=manifests, history=history, closed_deliveries=deliveries)))


if __name__ == "__main__":
    main()
