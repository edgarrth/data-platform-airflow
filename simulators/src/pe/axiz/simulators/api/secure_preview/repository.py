"""Consultas del visor de liquidaciones. El router autentica antes de llamar a este módulo."""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from uuid import UUID, uuid4

import psycopg
import tink
from pe.axiz.data_engineering.security.crypto import FieldContext, decrypt_sensitive_field
from pe.axiz.data_engineering.security.crypto.keysets import KeyProvider, KeyUnavailable
from psycopg.rows import dict_row

ConnectionFactory = Callable[[], psycopg.Connection]


class PreviewError(Exception):
    def __init__(self, status: int, code: str):
        super().__init__(code)
        self.status = status
        self.code = code


@dataclass(frozen=True)
class Principal:
    name: str
    role: str
    purposes: frozenset[str]


@dataclass(frozen=True)
class Revealed:
    request_id: UUID
    release_id: str
    value: str = field(repr=False)


@dataclass(frozen=True)
class Preview:
    reader: ConnectionFactory
    writer: ConnectionFactory
    provider: KeyProvider

    @contextmanager
    def snapshot(self) -> Iterator[psycopg.Connection]:
        """Sesión dedicada. Fijar el lock antes del snapshot y soltarlo al cerrar la sesión."""
        with self.reader() as conn:
            if not conn.autocommit:
                raise PreviewError(503, "READER_CONFIGURATION")
            conn.execute("SET statement_timeout = '3s'")
            locked = conn.execute(
                "SELECT pg_try_advisory_lock_shared(hashtextextended('edep.semantic.release', 0))"
            ).fetchone()
            if not locked or not locked[0]:
                raise PreviewError(503, "RELEASE_BUSY")
            with conn.transaction():
                conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                yield conn

    def masked(
        self, *, after: str = "", limit: int = 25, expected: str | None = None
    ) -> list[dict]:
        if not 1 <= limit <= 100:
            raise ValueError("Límite del visor inválido")
        try:
            with self.snapshot() as conn, conn.cursor(row_factory=dict_row) as cursor:
                if expected is not None:
                    current = conn.execute(
                        "SELECT release_id FROM secure_preview.settlements_current LIMIT 1"
                    ).fetchone()
                    if not current or current[0] != expected:
                        raise PreviewError(409, "RELEASE_CHANGED")
                return cursor.execute(
                    """
                    SELECT release_id, committed_at, settlement_id, business_date, currency,
                           gross_amount, fee, net_amount, beneficiary_account_masked
                    FROM secure_preview.settlements_current
                    WHERE settlement_id > %s ORDER BY settlement_id LIMIT %s
                """,
                    (after, limit),
                ).fetchall()
        except psycopg.Error:
            raise PreviewError(503, "READER_UNAVAILABLE") from None

    def _audit(self, request_id, principal, purpose, settlement, release, decision, code):
        try:
            with self.writer() as conn, conn.transaction():
                conn.execute("SET LOCAL statement_timeout = '3s'")
                conn.execute("SET LOCAL synchronous_commit = on")
                conn.execute(
                    """
                    INSERT INTO control.secure_preview_audit
                        (request_id, principal, role_name, purpose_code, settlement_id,
                         release_id, decision, code)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                """,
                    (
                        request_id,
                        principal.name,
                        principal.role,
                        purpose,
                        settlement,
                        release,
                        decision,
                        code,
                    ),
                )
        except psycopg.Error:
            raise PreviewError(503, "AUDIT_UNAVAILABLE") from None

    def deny(self, principal: Principal, code: str) -> None:
        self._audit(uuid4(), principal, "INVALID", None, None, "DENY", code)

    def _read(self, conn, settlement: str, expected: str) -> str:
        current = conn.execute(
            "SELECT release_id FROM secure_preview.settlements_current LIMIT 1"
        ).fetchone()
        if current is None:
            raise PreviewError(503, "WAITING_RELEASE")
        if current[0] != expected:
            raise PreviewError(409, "RELEASE_CHANGED")
        row = conn.execute(
            """
            SELECT beneficiary_account_ciphertext, crypto_record_version, crypto_profile_version,
                   crypto_contract_version, crypto_keyset_ref, crypto_keyset_version
            FROM secure_preview.settlements_current
            WHERE release_id = %s AND settlement_id = %s
        """,
            (expected, settlement),
        ).fetchone()
        if not row:
            raise PreviewError(404, "NOT_FOUND")
        if row[4] != "settlements_field":
            raise PreviewError(503, "FIELD_UNAVAILABLE")
        try:
            context = FieldContext(
                record_id=settlement,
                record_version=row[1],
                profile_version=row[2],
                contract_version=row[3],
                keyset_version=row[5],
            )
            return decrypt_sensitive_field(row[0], context, self.provider.field(context))
        except (ValueError, KeyUnavailable, tink.TinkError):
            raise PreviewError(503, "FIELD_UNAVAILABLE") from None

    def reveal(self, principal: Principal, settlement: str, release: str, purpose: str) -> Revealed:
        request_id = uuid4()
        allowed = purpose in principal.purposes
        try:
            if principal.role != "preview_reveal" or not allowed:
                raise PreviewError(403, "FORBIDDEN")
            with self.snapshot() as conn:
                value = self._read(conn, settlement, release)
                self._audit(
                    request_id, principal, purpose, settlement, release, "ALLOW", "PREPARED"
                )
            return Revealed(request_id, release, value)
        except PreviewError as error:
            if error.code != "AUDIT_UNAVAILABLE":
                self._audit(
                    request_id,
                    principal,
                    purpose if allowed else "INVALID",
                    None,
                    None,
                    "DENY",
                    error.code,
                )
            raise
        except psycopg.Error:
            raise PreviewError(503, "READER_UNAVAILABLE") from None
