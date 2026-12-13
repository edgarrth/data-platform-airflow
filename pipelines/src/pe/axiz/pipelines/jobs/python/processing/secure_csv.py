"""P11. Abrir el original en memoria y exponer sólo las filas protegidas tras EOF."""

import csv
import hashlib
import json
import re
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal

from pe.axiz.data_engineering.security.crypto import (
    FieldContext,
    Original,
    RawContext,
    encrypt_sensitive_field,
    open_verified_raw,
)

COLUMNS = (
    "settlement_id",
    "transaction_id",
    "gross_amount",
    "fee",
    "net_amount",
    "currency",
    "business_date",
    "beneficiary_account_ref",
)
MONEY = re.compile(r"-?[0-9]{1,16}(?:\.[0-9]{1,2})?")
ID = re.compile(r"[a-zA-Z0-9_-]{1,128}")
MAX_LINE = 16_384


@dataclass(frozen=True)
class Settlement:
    settlement_id: str | None
    transaction_id: str | None
    gross_amount: Decimal | None
    fee: Decimal | None
    net_amount: Decimal | None
    currency: str | None
    business_date: date | None
    beneficiary_account_ciphertext: bytes | None = field(repr=False)
    beneficiary_account_masked: str | None
    crypto_record_version: str
    crypto_profile_version: str
    crypto_contract_version: str
    crypto_keyset_ref: str
    crypto_keyset_version: str


@dataclass(frozen=True)
class Candidate:
    records: tuple[Settlement, ...]
    lines: int
    missing: tuple[int, ...]
    invalid: tuple[int, ...]
    conflicts: int


def _parse(values, missing, invalid):
    parsed = []
    for index, value in enumerate(values):
        valid = True
        result = value
        if not value.strip():
            missing[index] += 1
            if index != 7:
                result = None
        elif index < 2:
            valid = ID.fullmatch(value) is not None
        elif index <= 4:
            valid = MONEY.fullmatch(value) is not None
            if valid:
                result = Decimal(value)
                if index == 2 and result < 0:
                    valid = False
        elif index == 5:
            valid = value in ("PEN", "USD")
        elif index == 6:
            try:
                result = date.fromisoformat(value)
                valid = result.isoformat() == value
            except ValueError:
                valid = False
        if index == 7 and value:
            valid = re.fullmatch(r"SYN-ACCT-[0-9]{8}", value) is not None
        invalid[index] += int(not valid)
        parsed.append(result if valid or index == 7 else None)
    return parsed


def read_candidate(
    stream,
    context: RawContext,
    original: Original,
    provider,
    field_version: str,
    *,
    max_records: int = 100_000,
) -> Candidate:
    if context.contract_version != "2" or context.profile_version != "1":
        raise ValueError("Contrato de liquidaciones no admitido")
    records = []
    seen = {}
    conflicts = set()
    missing = [0] * len(COLUMNS)
    invalid = [0] * len(COLUMNS)
    pending = bytearray()
    header = False
    lines = 0
    primitive = None

    def consume(line):
        nonlocal header, lines, primitive
        if len(line) > MAX_LINE:
            raise ValueError("Registro fuera de presupuesto")
        try:
            values = next(csv.reader([line.decode("utf-8")], strict=True))
        except (UnicodeError, csv.Error, StopIteration):
            raise ValueError("Registro CSV ilegible") from None
        if not header:
            if tuple(values) != COLUMNS:
                raise ValueError("Cabecera incompatible")
            header = True
            return
        lines += 1
        if lines > max_records or len(values) != len(COLUMNS):
            raise ValueError("Estructura o presupuesto de CSV inválido")
        *columns, plain = _parse(values, missing, invalid)
        identity = columns[0]
        # La huella lógica queda sólo en memoria durante el dedup. Nunca se exporta.
        if identity:
            fingerprint = hashlib.sha256(json.dumps(values).encode()).digest()
            if identity in seen:
                if seen[identity] != fingerprint:
                    conflicts.add(identity)
                return
            seen[identity] = fingerprint
        aad = FieldContext(
            record_id=identity or f"invalid:{lines}",
            record_version=context.capture_id,
            keyset_version=field_version,
            profile_version="1",
            contract_version="2",
        )
        encrypted = None
        if plain:
            if primitive is None:
                primitive = provider.field(aad)
            encrypted = encrypt_sensitive_field(plain, aad, primitive)
        records.append(
            Settlement(
                *columns,
                encrypted,
                "SYN-ACCT-********" if plain else None,
                aad.record_version,
                aad.profile_version,
                aad.contract_version,
                "settlements_field",
                aad.keyset_version,
            )
        )

    def stage(block):
        pending.extend(block)
        start = 0
        while (end := pending.find(b"\n", start)) >= 0:
            consume(pending[start:end].removesuffix(b"\r"))
            start = end + 1
        del pending[:start]
        if len(pending) > MAX_LINE:
            raise ValueError("Registro fuera de presupuesto")

    open_verified_raw(
        stream, context, provider.raw(context), original=original, stage_private=stage
    )
    if pending:
        consume(pending)
    if not header:
        raise ValueError("Falta cabecera CSV")
    return Candidate(tuple(records), lines, tuple(missing), tuple(invalid), len(conflicts))
