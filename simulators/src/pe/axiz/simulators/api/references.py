"""Contrato HTTP de las dos fuentes de P08 sobre un seed inmutable."""

import hashlib
import hmac
import json
from collections import deque
from datetime import UTC, datetime
from pathlib import Path
from threading import Lock

from fastapi import APIRouter, Query, Request
from fastapi.responses import JSONResponse
from itsdangerous import BadData, URLSafeSerializer


def utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() is None:
        raise ValueError("Se requiere fecha con zona")
    return parsed.astimezone(UTC)


def reference_router(
    path: Path, bearer: str, faults: dict[str, list[int]] | None = None
) -> APIRouter:
    if len(bearer) < 32 or not bearer.isascii():
        raise ValueError("Credencial fuente inválida")
    router = APIRouter()
    signer = URLSafeSerializer(bearer, salt="source-page-v1")
    lock = Lock()
    pending = {route: deque(codes) for route, codes in (faults or {}).items()}
    if any(len(q) > 5 or not set(q) <= {429, 500} for q in pending.values()):
        raise ValueError("Fallos de ensayo no admitidos")
    seed_id = None
    records = {}

    def load() -> bool:
        nonlocal seed_id, records
        with lock:
            if seed_id:
                return True
            if not path.is_file():
                return False
            try:
                raw = path.read_bytes()
                rows = json.loads(raw)
                for resource in ("customers", "fx-rates"):
                    keys = [(utc(x["updated_at"]), x["business_id"]) for x in rows[resource]]
                    if not keys or keys != sorted(set(keys)):
                        return False
            except (OSError, ValueError, KeyError, TypeError):
                return False
            records = rows
            seed_id = hashlib.sha256(raw).hexdigest()
            return True

    @router.get("/health/live")
    def live():
        return {"status": "LIVE"}

    @router.get("/health/ready")
    def ready():
        if not load():
            return JSONResponse({"status": "WAITING_SEED"}, status_code=503)
        return {"status": "READY", "seed_id": seed_id}

    @router.get("/v1/{resource}")
    def page(
        request: Request,
        resource: str,
        limit: int = Query(100, ge=1, le=500),
        cursor: str | None = Query(None, max_length=2048),
        since: str | None = None,
        until: str | None = None,
    ):
        if resource not in {"customers", "fx-rates"}:
            return JSONResponse({"code": "UNKNOWN_RESOURCE"}, status_code=404)
        auth = request.headers.get("authorization", "")
        if not auth.startswith("Bearer "):
            return JSONResponse(
                {"code": "UNAUTHORIZED"}, status_code=401, headers={"WWW-Authenticate": "Bearer"}
            )
        if not hmac.compare_digest(auth.encode(), ("Bearer " + bearer).encode()):
            return JSONResponse({"code": "FORBIDDEN"}, status_code=403)
        if not load():
            return JSONResponse({"code": "WAITING_SEED"}, status_code=503)
        scope = [seed_id, resource, since, until, limit]
        try:
            start = utc(since) if since else None
            stop = utc(until) if until else None
            if start and stop and start >= stop:
                raise ValueError
            offset = 0
            if cursor is not None:
                signed, offset = signer.loads(cursor)
                if signed != scope or type(offset) is not int or offset <= 0:
                    raise ValueError
        except (BadData, ValueError, TypeError, OverflowError):
            return JSONResponse({"code": "INVALID_WINDOW_OR_CURSOR"}, status_code=400)
        with lock:
            if pending.get(resource):
                status = pending[resource].popleft()
                return JSONResponse(
                    {"code": "SIMULATED_FAILURE"}, status_code=status, headers={"Retry-After": "1"}
                )
        data = [
            row
            for row in records[resource]
            if (not start or utc(row["updated_at"]) >= start)
            and (not stop or utc(row["updated_at"]) < stop)
        ]
        end = offset + limit
        return JSONResponse(
            {
                "seed_id": seed_id,
                "items": data[offset:end],
                "next_cursor": signer.dumps([scope, end]) if end < len(data) else None,
                "total": len(data),
            },
            headers={"Cache-Control": "no-store"},
        )

    return router
