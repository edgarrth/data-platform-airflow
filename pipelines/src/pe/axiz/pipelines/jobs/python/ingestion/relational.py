"""Lecturas de PostgreSQL sin escribir progreso en la base fuente."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta
from threading import Barrier
from time import monotonic
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

MASTERS = ("customers", "cards", "merchants", "terminals")
KEYS = {
    "customers": "customer_id",
    "cards": "card_id",
    "merchants": "merchant_id",
    "terminals": "terminal_id",
    "authorizations": "authorization_id",
}


@dataclass(frozen=True, order=True)
class Cursor:
    instant: datetime
    key: str

    def __post_init__(self):
        if self.instant.utcoffset() is None:
            raise ValueError("Cursor sin zona horaria")


@dataclass(frozen=True)
class Extraction:
    rows: int
    pages: int
    last: Cursor | None


def scan(
    conn,
    table,
    consume,
    *,
    upper=None,
    lower=None,
    page_size=1000,
    overlap=timedelta(0),
    deadline=None,
):
    if table not in KEYS or not 1 <= page_size <= 10_000 or overlap < timedelta(0):
        raise ValueError("Extracción inválida")
    if upper is not None and upper.utcoffset() is None:
        raise ValueError("Frontera sin zona horaria")
    if lower and (upper is None or lower.instant > upper):
        raise ValueError("Ventana inválida")
    key = KEYS[table]
    pos = Cursor(lower.instant - overlap, "") if lower and overlap else lower
    rows = pages = 0
    while True:
        if deadline is not None and monotonic() >= deadline:
            raise TimeoutError("Expiró el corte de PostgreSQL")
        filters = []
        params = []
        if pos:
            filters.append(sql.SQL("(updated_at,{})>(%s,%s)").format(sql.Identifier(key)))
            params.extend([pos.instant, pos.key])
        if upper:
            filters.append(sql.SQL("updated_at<=%s"))
            params.append(upper)
        query = sql.SQL("SELECT * FROM payments.{} {} ORDER BY updated_at,{} LIMIT %s").format(
            sql.Identifier(table),
            sql.SQL("WHERE ") + sql.SQL(" AND ").join(filters) if filters else sql.SQL(""),
            sql.Identifier(key),
        )
        with conn.cursor(row_factory=dict_row) as cur:
            batch = cur.execute(query, [*params, page_size]).fetchall()
        if not batch:
            break
        last = Cursor(batch[-1]["updated_at"], batch[-1][key])
        if pos and last.instant < pos.instant:
            raise ValueError("Paginación fuera de orden")
        consume(table, pages, batch)
        pos = last
        pages += 1
        rows += len(batch)
        if len(batch) < page_size:
            break
    return Extraction(rows, pages, pos if pages else None)


def incremental(
    conn, table, consume, *, lower=None, upper=None, page_size=1000, overlap=timedelta(minutes=15)
):
    if conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
        raise ValueError("Se requiere una sesión dedicada")
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        end = upper or conn.execute("SELECT transaction_timestamp()").fetchone()[0]
        result = scan(
            conn, table, consume, upper=end, lower=lower, overlap=overlap, page_size=page_size
        )
    return end, result


def extract_full_consistent(config, consume, *, page_size=1000, timeout=120):
    """El consumidor escribe sólo intentos privados. El llamador confirma las cuatro tablas juntas."""
    if not 1 <= timeout <= 1800:
        raise ValueError("Presupuesto de snapshot inválido")
    cut = uuid4()
    deadline = monotonic() + timeout
    slot = "p06_" + cut.hex
    options = {
        **config,
        "connect_timeout": min(timeout, 10),
        "autocommit": True,
        "options": f"-c statement_timeout={timeout * 1000} -c idle_in_transaction_session_timeout={timeout * 1000}",
    }
    ready = Barrier(len(MASTERS), timeout=timeout)
    with psycopg.connect(**options, replication="database") as replication:
        row = replication.execute(
            sql.SQL("CREATE_REPLICATION_SLOT {} TEMPORARY LOGICAL pgoutput EXPORT_SNAPSHOT").format(
                sql.Identifier(slot)
            )
        ).fetchone()
        point, snapshot = row[1:3]
        if not point or not snapshot:
            raise ValueError("Corte sin punto consistente o snapshot")

        def read(table):
            try:
                with psycopg.connect(**options) as conn, conn.transaction():
                    conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                    conn.execute(
                        sql.SQL("SET TRANSACTION SNAPSHOT {}").format(sql.Literal(snapshot))
                    )
                    ready.wait()
                    return scan(conn, table, consume, page_size=page_size, deadline=deadline)
            except BaseException:
                ready.abort()
                raise

        with ThreadPoolExecutor(max_workers=len(MASTERS)) as pool:
            futures = {table: pool.submit(read, table) for table in MASTERS}
            results = {table: future.result() for table, future in futures.items()}
    if monotonic() >= deadline:
        raise TimeoutError("Extracción de tablas maestras fuera de plazo")
    return cut, point, results
