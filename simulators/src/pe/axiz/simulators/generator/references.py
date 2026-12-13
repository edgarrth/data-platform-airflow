"""Datos fuente deterministas para el simulador REST de clientes y cotizaciones."""

import hashlib
import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from random import Random


def generate(start: date, *, seed: int, customers: int = 1000, days: int = 30) -> dict:
    if not 1 <= customers <= 5000 or not 1 <= days <= 366:
        raise ValueError("Escenario fuera del rango admitido")
    random = Random(seed)
    profiles, rates = [], []
    for offset in range(days):
        day = start + timedelta(days=offset)
        updated = datetime(day.year, day.month, day.day, 13, tzinfo=UTC).isoformat()
        for currency in ("PEN", "USD"):
            rate = (
                Decimal("1.000000")
                if currency == "PEN"
                else Decimal(random.randint(3500000, 3999999)).scaleb(-6)
            )
            rates.append(
                {
                    "business_id": f"{day}-{currency}-PEN",
                    "updated_at": updated,
                    "business_date": day.isoformat(),
                    "currency": currency,
                    "target_currency": "PEN",
                    "rate": str(rate),
                }
            )
        for number in range(offset, customers, days):
            profiles.append(
                {
                    "business_id": f"EXT-{number + 1:06}",
                    "updated_at": updated,
                    "customer_ref": f"CUST-{number + 1:06}",
                    "segment": random.choice(["retail", "business", "premium"]),
                    "country": "PE",
                    "business_date": day.isoformat(),
                }
            )
    return {"customers": profiles, "fx-rates": rates}


def seed_file(path: Path, start: date, *, seed: int, customers: int = 1000, days: int = 30) -> str:
    raw = json.dumps(
        generate(start, seed=seed, customers=customers, days=days),
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    digest = hashlib.sha256(raw).hexdigest()
    if path.exists():
        if path.read_bytes() != raw:
            raise ValueError("Hay otro escenario en este destino")
        return digest
    with path.open("xb") as handle:
        handle.write(raw)
    return digest
