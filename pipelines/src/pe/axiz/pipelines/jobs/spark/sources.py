"""Lectores de las publicaciones de Bronze con validación de la cadena de hashes."""

import base64
import hashlib
import json
from collections import defaultdict
from contextlib import closing
from datetime import UTC, datetime, timedelta

from ..python.bronze_paths import check_manifest
from ..python.ingestion import polling
from ..python.processing.conformance import (
    Rejection,
    business,
    calendar_day,
    currency,
    fx_rate,
    utc,
    versions,
)
from ..python.streaming.dispatch import records


def read(s3, ref, limit=16 * 2**20):
    uri = ref["uri"] if "uri" in ref else "s3://bronze/" + ref["key"]
    if not uri.startswith("s3://bronze/") or ".." in uri:
        raise ValueError("Referencia fuera de Bronze")
    with closing(s3.get_object(Bucket="bronze", Key=uri[12:])["Body"]) as stream:
        raw = stream.read(limit + 1)
    if (
        len(raw) > limit
        or len(raw) != ref.get("bytes", len(raw))
        or hashlib.sha256(raw).hexdigest() != ref["sha256"]
    ):
        raise ValueError("Fallo de integridad en la cadena de Bronze")
    return raw


def changes(db, s3, inputs, table):
    for window in inputs["streams"][table]:
        for record in records(db, s3, window):
            if not record["value"]:
                continue
            data = json.loads(base64.b64decode(record["value"], validate=True))
            provenance = dict(
                _window=window["window_id"],
                _partition=record["partition"],
                _offset=record["offset"],
            )
            if table == "payments":
                yield {**data, **provenance}
                continue
            payload = data["payload"]
            row = payload["before"] if payload["op"] == "d" else payload["after"]
            if isinstance(row, str):
                from bson.json_util import loads

                row = loads(row)
            deleted = payload["op"] == "d" or row.get("deleted_at") is not None
            if payload["op"] == "d":
                source = payload["source"]
                us = source["ts_us"] if source.get("ts_us") else source["ts_ms"] * 1000
                moment = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=us)
                row.update(
                    source_version=row["source_version"] + 1, effective_at=moment.isoformat()
                )
            if row.get("deleted_at") is not None:
                row["effective_at"] = row["deleted_at"]
            if table in ("customers", "authorizations"):
                row["_decimal_binary"] = True
            yield {**row, **provenance, "deleted": deleted}


def references(db, s3, inputs):
    values = defaultdict(dict)
    for publication in inputs["publications"]["master_data"]:
        bundle = json.loads(read(s3, publication))
        if bundle["batch_id"] != publication["batch"]:
            raise ValueError("Lote ajeno al corte")
        for ref in bundle["datasets"]:
            manifest = json.loads(read(s3, ref))
            table = manifest["table"]
            if table not in ("cards", "terminals"):
                continue
            for page in manifest["pages"]:
                for row in json.loads(read(s3, page)):
                    key = row[table[:-1] + "_id"], row["source_version"]
                    if key in values[table] and values[table][key] != row:
                        raise Rejection("VERSION_CONFLICT", {**row, "_batch": publication["batch"]})
                    values[table][key] = row
    for table in ("customers", "merchants"):
        values[table] = versions(changes(db, s3, inputs, table), table[:-1] + "_id")
    for publication in inputs["publications"]["customer_fx"]:
        document = json.loads(read(s3, publication))
        for ref in document["indexes"]:
            idx = json.loads(read(s3, ref))
            table = {"customers": "profiles", "fx-rates": "fx_rates"}[idx["route"]]
            for part in idx["parts"]:
                for row in json.loads(read(s3, part))["items"]:
                    key = row.get("business_id")
                    if not key:
                        raise Rejection("INVALID_IDENTITY", row)
                    row["_batch"] = publication["batch"]
                    row["business_date"] = calendar_day(row)
                    if table == "fx_rates":
                        row["currency"] = currency(row)
                        row["rate"] = fx_rate(row)
                    prior = values[table].get(key)
                    if prior:
                        if table == "profiles" and row["customer_ref"] != prior["customer_ref"]:
                            raise Rejection("AMBIGUOUS_KEY", row)
                        if row["updated_at"] == prior["updated_at"] and business(prior) != business(
                            row
                        ):
                            raise Rejection("VERSION_CONFLICT", row)
                        if utc(row["updated_at"], row) < utc(prior["updated_at"], prior):
                            continue
                    values[table][key] = row
    return values


def polling_rows(s3, inputs, dataset):
    for publication in inputs["publications"][dataset]:
        doc = json.loads(read(s3, publication))
        key = publication["uri"].removeprefix("s3://bronze/")
        check_manifest(doc["window"], key)
        if doc["window"]["dataset"] != dataset or doc["window"]["batch_id"] != publication["batch"]:
            raise ValueError("Documento de otro lote")
        for index, page in enumerate(doc["tables"][dataset]["pages"]):
            if page["key"] != key.removesuffix("manifest.json") + f"{dataset}/{index:08}.raw":
                raise ValueError("Página ajena al manifiesto")
            raw = polling.read(s3, page)
            if dataset == "authorizations":
                yield from json.loads(raw)
            else:
                from bson import decode_all

                yield from decode_all(raw)
