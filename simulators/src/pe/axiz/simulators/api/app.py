"""Punto de entrada de source-api. El estado del visor es independiente del seed."""

import json
import logging
import os
from functools import partial
from pathlib import Path

import psycopg
import uvicorn
from fastapi import FastAPI
from pe.axiz.data_engineering.security.crypto.keysets import KeyProvider

from .references import reference_router
from .secure_preview.identity import Accounts
from .secure_preview.repository import Preview
from .secure_preview.router import create_router


class HealthFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        args = record.args
        return not (
            isinstance(args, tuple)
            and len(args) == 5
            and args[2] in ("/health/live", "/health/ready")
            and str(args[4]) == "200"
        )


def create_app() -> FastAPI:
    private = Path(os.environ.get("SOURCE_SECRETS", "/run/secrets"))
    field = Path(os.environ.get("PREVIEW_FIELD_MOUNT", str(private / "crypto/field")))
    seed = Path(os.environ.get("SOURCE_DATA", "/opt/source/seed.json"))
    host = os.environ.get("PG_PLATFORM_HOST", "postgres-platform")
    port = int(os.environ.get("PG_PLATFORM_PORT", "5432"))
    app = FastAPI(title="Axiz source-api", docs_url=None, redoc_url=None, openapi_url=None)
    faults = json.loads(os.environ.get("SOURCE_FAULTS") or "{}")
    app.include_router(
        reference_router(seed, (private / "source_token").read_text().strip(), faults)
    )
    approved = {
        ("settlements_field", v): bytes.fromhex(sha)
        for v, sha in json.loads((private / "field_registry").read_text()).items()
    }

    def connection(database, role):
        return psycopg.connect(
            host=host,
            port=port,
            dbname=database,
            user=role,
            password=(private / role).read_text().strip(),
            connect_timeout=4,
            autocommit=True,
            application_name="secure-preview",
        )

    preview = Preview(
        partial(connection, "warehouse", "preview_reader"),
        partial(connection, "platform_control", "preview_audit_writer"),
        KeyProvider({"field": field}, approved),
    )
    app.include_router(create_router(preview, Accounts(private / "preview_accounts")))
    logging.getLogger("uvicorn.access").addFilter(HealthFilter())
    return app


if __name__ == "__main__":
    uvicorn.run(
        "pe.axiz.simulators.api.app:create_app",
        factory=True,
        host=os.environ.get("SOURCE_BIND", "127.0.0.1"),
        port=8000,
        proxy_headers=False,
        server_header=False,
    )
