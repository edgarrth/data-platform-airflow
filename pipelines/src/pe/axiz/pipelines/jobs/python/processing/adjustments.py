"""Asignación por identidad y versión de origen de los ajustes financieros de P11."""

from dataclasses import dataclass, replace
from datetime import date
from decimal import Decimal
from typing import Literal


@dataclass(frozen=True)
class Adjustment:
    adjustment_id: str
    source_version: int
    settlement_id: str
    transaction_id: str
    merchant_id: str
    currency: str
    amount: Decimal
    effective: date
    first_admitted: date
    inclusion: Literal["INCLUDED", "POST_SETTLEMENT"]
    authorization: tuple[str, str] | None = None


@dataclass(frozen=True)
class Amounts:
    included: Decimal
    post: Decimal
    net_expected: Decimal
    net_current: Decimal
    pending: tuple[str, ...]
    classification_errors: tuple[str, ...]


def reconcile(
    *,
    settlement_id: str,
    transaction_id: str,
    merchant_id: str,
    currency: str,
    business_date: date,
    csv_admitted: date,
    base: Decimal,
    adjustments: list[Adjustment],
    oracle: dict[tuple[str, int, str], str],
    max_age: int = 31,
    prior: dict[str, Adjustment] | None = None,
    corrected_csv: bool = False,
) -> Amounts:
    if max_age < 0 or not base.is_finite() or base != base.quantize(Decimal("0.01")):
        raise ValueError("Parámetros monetarios o de plazo inválidos")
    versions = {}
    for adj in adjustments:
        if (adj.settlement_id, adj.transaction_id, adj.merchant_id, adj.currency) != (
            settlement_id,
            transaction_id,
            merchant_id,
            currency,
        ):
            raise ValueError("Ajuste sin asignación unívoca")
        if (
            not adj.adjustment_id.strip()
            or adj.source_version <= 0
            or adj.inclusion not in {"INCLUDED", "POST_SETTLEMENT"}
            or not adj.amount.is_finite()
            or abs(adj.amount) >= Decimal("1e16")
            or adj.amount != adj.amount.quantize(Decimal("0.01"))
        ):
            raise ValueError("Contrato de ajuste inválido")
        identity = (adj.adjustment_id, adj.source_version)
        if versions.setdefault(identity, adj) != adj:
            raise ValueError("Versiones de ajuste contradictorias")
    latest = {}
    for _, adj in sorted(versions.items()):
        earlier = latest.get(adj.adjustment_id) or (prior or {}).get(adj.adjustment_id)
        if earlier and earlier.source_version > adj.source_version:
            raise ValueError("Retroceso de versión de ajuste")
        if (
            earlier
            and earlier.source_version == adj.source_version
            and (replace(earlier, authorization=adj.authorization) != adj)
        ):
            raise ValueError("Cambió una versión ya admitida")
        if earlier and earlier.inclusion != adj.inclusion and not corrected_csv:
            raise ValueError("Reclasificación sin revisión conjunta")
        latest[adj.adjustment_id] = adj
    selected = {}
    pending = set()
    for adj in latest.values():
        if adj.inclusion == "INCLUDED":
            if adj.effective > csv_admitted:
                raise ValueError("Ajuste incluido posterior a la admisión del CSV")
        else:
            if adj.effective < business_date:
                raise ValueError("Ajuste posterior fuera de ventana")
            if (adj.first_admitted - business_date).days > max_age and not (
                adj.authorization
                and len(adj.authorization) == 2
                and all(item.strip() for item in adj.authorization)
            ):
                pending.add(adj.adjustment_id)
                continue
        selected[adj.adjustment_id] = adj
    included = post = Decimal("0.00")
    errors = []
    for adj in selected.values():
        if oracle.get((adj.adjustment_id, adj.source_version, settlement_id)) != adj.inclusion:
            errors.append(adj.adjustment_id)
        if adj.inclusion == "INCLUDED":
            included += adj.amount
        else:
            post += adj.amount
    return Amounts(
        included,
        post,
        base + included,
        base + included + post,
        tuple(sorted(pending)),
        tuple(errors),
    )
