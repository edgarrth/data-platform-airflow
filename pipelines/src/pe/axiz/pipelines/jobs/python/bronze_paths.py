"""Rutas relativas al bucket bronze. Las ubicaciones previas sólo sirven para lectura."""

import re
from uuid import UUID

from .streaming.signals import ROUTES

BATCH_ROOTS = {
    "authorizations": "payments/authorizations",
    "settlements": "payments/settlements",
    "fees": "payments/fees",
    "adjustments": "payments/adjustments",
    "master_data": "reference/masters",
    "customer_fx": "reference/customer_fx",
    "disputes": "risk/dispute_cases",
}
HISTORY_ROOTS = {
    "P06": "risk/credit_and_merchant_history",
    "P07": "risk/fraud_investigations",
}


def poll_prefix(window):
    dataset = window["dataset"]
    if dataset not in ("authorizations", "disputes") or window["mode"] not in (
        "snapshot",
        "incremental",
        "full",
    ):
        raise ValueError("Ruta de extracción desconocida")
    batch = UUID(str(window["batch_id"]))
    attempt = UUID(str(window["attempt_id"]))
    return f"{BATCH_ROOTS[dataset]}/route={window['mode']}/batch_id={batch}/attempt_id={attempt}/"


def check_manifest(window, key):
    base = poll_prefix(window)
    roots = [base]
    if window["dataset"] == "disputes":
        roots.append("documents/" + base.removeprefix(BATCH_ROOTS["disputes"] + "/"))
    if not any(
        key.startswith(prefix) and re.fullmatch(r"[0-9a-f]{32}/manifest\.json", key[len(prefix) :])
        for prefix in roots
    ):
        raise ValueError("Manifest de otra ruta")


def stream_key(generation, topic, digest):
    if topic not in ROUTES or not isinstance(digest, bytes) or len(digest) != 32:
        raise ValueError("Tópico o huella de streaming inválidos")
    return f"stream/{topic}/generation={UUID(str(generation))}/{digest.hex()}.jsonl"


def check_stream_key(path, generation, topic, digest):
    current = stream_key(generation, topic, digest)
    legacy = f"stream/{UUID(str(generation))}/{topic}/{digest.hex()}.jsonl"
    if path not in (current, legacy):
        raise ValueError("Ruta de entrega no autorizada")
