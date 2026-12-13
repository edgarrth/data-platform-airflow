"""Reglas deterministas de negocio sobre los registros del corte Bronze."""

import base64
import binascii
import hashlib
import json
import re
import unicodedata
from collections import defaultdict
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation


class Rejection(ValueError):
    def __init__(self, rule, row):
        super().__init__(rule)
        self.rule = rule
        self.ref = {
            k: row[k]
            for k in ("_window", "_partition", "_offset", "_page", "_batch", "_index")
            if k in row
        }
        self.digest = hashlib.sha256(json.dumps(row, sort_keys=True, default=str).encode()).digest()


def utc(value, row):
    try:
        moment = value if isinstance(value, datetime) else datetime.fromisoformat(value)
        if moment.tzinfo is None:
            raise ValueError
        return moment.astimezone(UTC)
    except (ValueError, TypeError, OverflowError) as exc:
        raise Rejection("INVALID_TIMESTAMP", row) from exc


def token(value):
    return unicodedata.normalize("NFKC", value).strip().upper() if isinstance(value, str) else ""


def calendar_day(row):
    try:
        return date.fromisoformat(row["business_date"])
    except (ValueError, TypeError, KeyError) as exc:
        raise Rejection("INVALID_DATE", row) from exc


def fx_rate(row):
    try:
        rate = Decimal(row["rate"])
        if (
            not rate.is_finite()
            or not 0 < rate < 10**10
            or rate != rate.quantize(Decimal(".00000001"))
            or row["target_currency"] != "PEN"
        ):
            raise ValueError
        return rate
    except (InvalidOperation, ValueError, TypeError, KeyError) as exc:
        raise Rejection("INVALID_FX", row) from exc


def currency(row):
    code = {"SOLES": "PEN", "SOL": "PEN", "S/": "PEN", "DÓLARES": "USD"}.get(
        token(row.get("currency")), token(row.get("currency"))
    )
    if code not in {"PEN", "USD"}:
        raise Rejection("UNKNOWN_CURRENCY", row)
    return code


def money(value, row, *, binary=False, zero=False):
    try:
        if hasattr(value, "to_decimal"):
            amount = value.to_decimal()
        elif binary:
            payload = base64.b64decode(value, validate=True)
            if not 0 < len(payload) <= 8:
                raise ValueError
            amount = Decimal(int.from_bytes(payload, signed=True)).scaleb(-2)
        elif (
            isinstance(value, (int, Decimal, str))
            and not isinstance(value, bool)
            and re.fullmatch(r"[+-]?[0-9]+(?:[.][0-9]+)?", str(value).strip())
        ):
            amount = Decimal(str(value).strip())
        else:
            raise ValueError
        if (
            not amount.is_finite()
            or amount < 0
            or (not zero and not amount)
            or amount >= 10**16
            or amount != amount.quantize(Decimal("0.01"))
        ):
            raise ValueError
        return amount.quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError, TypeError, binascii.Error) as exc:
        raise Rejection("INVALID_AMOUNT", row) from exc


def signed_money(row):
    raw = str(row["amount"]).strip()
    if not re.fullmatch(r"[+-]?[0-9]+(?:[.][0-9]+)?", raw):
        raise Rejection("INVALID_AMOUNT", row)
    value = money(raw.removeprefix("-"), row)
    return -value if raw.startswith("-") else value


def business(row):
    return {k: v for k, v in row.items() if not k.startswith("_") or k == "_id"}


def versions(rows, key):
    """Comprobar también revisiones históricas, aunque llegue antes una más nueva."""
    seen = {}
    for row in rows:
        identity = row.get(key)
        version = row.get("source_version")
        if not identity or isinstance(version, bool) or not isinstance(version, int) or version < 1:
            raise Rejection("INVALID_IDENTITY", row)
        k = identity, version
        if k in seen:
            if business(seen[k]) != business(row):
                raise Rejection("VERSION_CONFLICT", row)
        else:
            seen[k] = row
    return seen


def latest(rows, key):
    by_key = {}
    for (identity, version), row in versions(rows, key).items():
        if identity not in by_key or version > by_key[identity]["source_version"]:
            by_key[identity] = row
    return [row for row in by_key.values() if not row.get("deleted")]


def history(table, records):
    """SCD2 por tiempo efectivo. Nunca fabricar la fecha de baja de una versión."""
    key, fields = {
        "customers": ("customer_id", ("segment", "country", "monthly_income")),
        "merchants": ("merchant_id", ("name_synthetic", "mcc", "status")),
    }[table]
    groups = defaultdict(dict)
    for (identity, version), raw in versions(records, key).items():
        row = raw.copy()
        effective = utc(row.get("effective_at") or row["updated_at"], row)
        if table == "customers":
            row["country"] = token(row["country"])
            row["segment"] = token(row["segment"]).lower()
            if row["country"] != "PE" or row["segment"] not in {"retail", "business", "premium"}:
                raise Rejection("UNKNOWN_PROFILE_CODE", raw)
            if row.get("monthly_income") is not None:
                row["monthly_income"] = money(
                    row["monthly_income"], row, binary=row.get("_decimal_binary", False), zero=True
                )
        else:
            row["status"] = token(row["status"])
            if not re.fullmatch("[0-9]{4}", row["mcc"]) or row["status"] not in {
                "ACTIVE",
                "INACTIVE",
                "SUSPENDED",
                "BLOCKED",
                "CLOSED",
            }:
                raise Rejection("UNKNOWN_MERCHANT_CODE", raw)
        attrs = {f: row.get(f) for f in fields}
        encoded = json.dumps(attrs, sort_keys=True, default=str, separators=(",", ":"))
        item = {
            key: identity,
            **attrs,
            "source_version": version,
            "source_system": "postgresql",
            "valid_from": effective,
            "record_id": f"{identity}:{version}",
            "attribute_hash": hashlib.sha256(encoded.encode()).hexdigest(),
            "updated_at": utc(row["updated_at"], row).isoformat(),
            "deleted": row.get("deleted", False),
        }
        if effective in groups[identity]:
            raise Rejection("EFFECTIVE_TIME_CONFLICT", row)
        groups[identity][effective] = item
    output = []
    for identity in sorted(groups):
        prior = None
        for moment, item in sorted(groups[identity].items()):
            if prior:
                if (
                    prior["attribute_hash"] == item["attribute_hash"]
                    and prior["deleted"] == item["deleted"]
                ):
                    continue
                prior.update(valid_to=moment, is_current=False)
            item.update(valid_to=None, is_current=not item["deleted"])
            output.append(item)
            prior = item
    return output


def key_map(customers, merchants, profiles, terminals):
    """Correspondencia declarada por la fuente. Una terminal se vincula al comercio propietario."""
    result = []
    lookup = {}
    for rows, entity in ((customers, "customer"), (merchants, "merchant")):
        group = defaultdict(list)
        for r in rows:
            if not r["deleted"]:
                group[r[entity + "_id"]].append(r)
        lookup[entity] = group
    seen = {}

    def add(system, kind, key, target, start, end):
        identity = (system, kind, key, start.isoformat())
        if identity in seen:
            if (target, end) != seen[identity]:
                raise Rejection("AMBIGUOUS_KEY", {"_key": identity})
            return
        seen[identity] = (target, end)
        result.append(
            dict(
                mapping_id=hashlib.sha256(json.dumps(identity).encode()).hexdigest(),
                source_system=system,
                entity_type=kind,
                source_key=key,
                canonical_key=target,
                valid_from=start,
                valid_to=end,
            )
        )

    for kind, refs in lookup.items():
        for key, intervals in refs.items():
            for interval in intervals:
                add("postgresql", kind, key, key, interval["valid_from"], interval["valid_to"])
    for row in profiles:
        target = row.get("customer_ref")
        if not target or target not in lookup["customer"] or not row.get("business_id"):
            raise Rejection("UNRESOLVED_PROFILE", row)
        for interval in lookup["customer"][target]:
            add(
                "rest",
                "customer",
                row["business_id"],
                target,
                interval["valid_from"],
                interval["valid_to"],
            )
    for row in terminals:
        target = row["merchant_id"]
        if target not in lookup["merchant"]:
            raise Rejection("UNRESOLVED_TERMINAL", row)
        add(
            "postgresql",
            "terminal_owner",
            row["terminal_id"],
            target,
            row["valid_from"],
            row["valid_to"],
        )
    latest_end = {}
    for link in sorted(
        result,
        key=lambda r: (r["source_system"], r["entity_type"], r["source_key"], r["valid_from"]),
    ):
        key = link["source_system"], link["entity_type"], link["source_key"]
        start, end = link["valid_from"], link["valid_to"]
        if (end and end <= start) or (
            key in latest_end and (latest_end[key] is None or latest_end[key] > start)
        ):
            raise Rejection("AMBIGUOUS_KEY", link)
        latest_end[key] = end
    return result
