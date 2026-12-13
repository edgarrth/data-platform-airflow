"""Lectores de las publicaciones de Bronze con validación de la cadena de hashes."""

import base64
import hashlib
import json
from collections import defaultdict
from contextlib import closing
from datetime import date
from decimal import Decimal

from ..python.bronze_paths import check_manifest
from ..python.ingestion import polling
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
            if table == "payments":
                yield data
                continue
            payload = data["payload"]
            row = payload["before"] if payload["op"] == "d" else payload["after"]
            if isinstance(row, str):
                from bson.json_util import loads

                row = loads(row)
            yield {**row, "deleted": payload["op"] == "d"}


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
                    values[table][row[table[:-1] + "_id"], row["source_version"]] = row
    for table in ("customers", "merchants"):
        for row in changes(db, s3, inputs, table):
            key = row[table[:-1] + "_id"], row["source_version"]
            if key in values[table] and values[table][key] != row and not row["deleted"]:
                raise ValueError("Versión CDC contradictoria")
            values[table][key] = row
    for publication in inputs["publications"]["customer_fx"]:
        document = json.loads(read(s3, publication))
        for ref in document["indexes"]:
            idx = json.loads(read(s3, ref))
            table = {"customers": "profiles", "fx-rates": "fx_rates"}[idx["route"]]
            for part in idx["parts"]:
                for row in json.loads(read(s3, part))["items"]:
                    row["business_date"] = date.fromisoformat(row["business_date"])
                    if table == "fx_rates":
                        row["rate"] = Decimal(row["rate"])
                    values[table][row["business_id"]] = row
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
