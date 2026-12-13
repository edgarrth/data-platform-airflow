"""Cliente de P08. Una página conserva exactamente el cuerpo JSON entregado por el origen."""

import json
import random
import time
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation

import httpx

ROUTES = ("customers", "fx-rates")


class ContractError(ValueError):
    """Error terminal del contrato. Los reintentos no deben ocultarlo."""


@dataclass(frozen=True)
class Page:
    raw: bytes
    count: int
    retries: int


def _get(client: httpx.Client, path: str, params: dict, attempts: int) -> tuple[bytes, int]:
    for retry in range(attempts):
        delay = 0
        try:
            with client.stream("GET", path, params=params) as response:
                if response.status_code == 200:
                    if response.headers.get("Content-Type", "").split(";")[0] != "application/json":
                        raise ContractError("Tipo de respuesta no admitido")
                    body = bytearray()
                    for chunk in response.iter_bytes(65536):
                        if len(body) + len(chunk) > 2**20:
                            raise ContractError("Página demasiado grande")
                        body.extend(chunk)
                    return bytes(body), retry
                if response.status_code != 429 and not 500 <= response.status_code < 600:
                    raise ContractError(f"HTTP de origen no recuperable {response.status_code}")
                hint = response.headers.get("Retry-After", "0")
                delay = int(hint) if hint.isdigit() and len(hint) < 6 else 0
        except httpx.TransportError:
            pass
        if retry + 1 < attempts:
            if delay > 30:
                raise TimeoutError("Retry-After excede el presupuesto del intento")
            time.sleep(max(delay, min(8, 2**retry)) + random.uniform(0, 0.25))
    raise TimeoutError("Se agotaron los reintentos de la API")


def validate(row: dict, route: str, start: datetime | None, end: datetime) -> tuple[datetime, str]:
    try:
        key = row["business_id"]
        instant = datetime.fromisoformat(row["updated_at"])
        date.fromisoformat(row["business_date"])
        if (
            not isinstance(key, str)
            or not key
            or instant.utcoffset() is None
            or instant >= end
            or (start and instant < start)
        ):
            raise ValueError
        if route == "customers":
            if not all(
                isinstance(row[k], str) and row[k] for k in ("customer_ref", "segment", "country")
            ):
                raise ValueError
        else:
            rate = Decimal(row["rate"])
            if (
                not isinstance(row["rate"], str)
                or not rate.is_finite()
                or rate <= 0
                or row["currency"] not in ("PEN", "USD")
                or row["target_currency"] != "PEN"
            ):
                raise ValueError
        return instant, key
    except (TypeError, ValueError, KeyError, InvalidOperation):
        raise ContractError("Registro API fuera de contrato") from None


def pages(
    client: httpx.Client, route: str, window: dict, *, limit=100, max_pages=100, attempts=4
) -> Iterator[Page]:
    if route not in ROUTES or not 1 <= limit <= 500 or not 1 <= attempts <= 6:
        raise ValueError("Configuración de extracción no válida")
    start = datetime.fromisoformat(window["since"]) if window["since"] else None
    end = datetime.fromisoformat(window["until"])
    params = {"limit": limit, "until": window["until"]}
    if start:
        params["since"] = window["since"]
    seen = set()
    previous = total = None
    count = 0
    for _ in range(max_pages):
        raw, retries = _get(client, f"/v1/{route}", params, attempts)
        try:
            data = json.loads(raw)
            items, cursor = data["items"], data["next_cursor"]
            if (
                data["seed_id"] != window["seed_id"]
                or not isinstance(items, list)
                or len(items) > limit
            ):
                raise ValueError
            if total is None:
                total = data["total"]
            if (
                type(total) is not int
                or data["total"] != total
                or not 0 <= total <= max_pages * limit
            ):
                raise ValueError
            if cursor is not None and (
                not isinstance(cursor, str)
                or not 1 <= len(cursor) <= 2048
                or cursor in seen
                or not items
            ):
                raise ValueError
        except (ValueError, KeyError, TypeError):
            raise ContractError("Página inválida, cursor repetido o seed divergente") from None
        for row in items:
            current = validate(row, route, start, end)
            if previous is not None and previous >= current:
                raise ContractError("Paginación sin orden estricto")
            previous = current
        count += len(items)
        if count > total or (cursor is None and count != total):
            raise ContractError("Total de origen inconsistente")
        yield Page(raw, len(items), retries)
        if cursor is None:
            return
        seen.add(cursor)
        params["cursor"] = cursor
    raise ContractError("Se excedió el máximo de páginas")
