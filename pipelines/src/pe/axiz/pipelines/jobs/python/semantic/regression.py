"""Ejecuta el contrato contra la versión candidata o publicada sin copiar filas."""

import psycopg

from .engine import GRAINS, METRICS, Intent, compile, execute
from .release import connection, verify


def exercise(key, active=False):
    schema = "semantic" if active else "semantic_candidate"
    with connection(active) as db:
        start, end = db.execute(
            f"SELECT min(business_date),max(business_date)+1 FROM {schema}.daily_payment_metrics"
        ).fetchone()
        if not start:
            raise ValueError("Sin datos para los controles")
        counts = {}
        for name in METRICS:
            intent = Intent(name, start, end, key, GRAINS.get(name, ("currency",)))
            if active:
                rows = execute(db, intent, "semantic_reader")["rows"]
            else:
                sql, args = compile(intent, "semantic_reader")
                with psycopg.RawCursor(db) as cur:
                    rows = cur.execute(
                        sql.replace("FROM semantic.", "FROM semantic_candidate."), args
                    ).fetchall()
            if not rows or any(row[-1] is None for row in rows):
                raise ValueError("Sin resultado verificable para " + name)
            counts[name] = len(rows)
            if name == "reconciliation_gap" and any(row[-1] for row in rows):
                raise ValueError("Diferencias sin explicar")
            if name == "captured_payment_volume":
                expected = db.execute(
                    f"SELECT currency,sum(captured_volume) FROM {schema}.daily_payment_metrics GROUP BY currency ORDER BY currency"
                ).fetchall()
                if rows != expected:
                    raise ValueError("Volumen inesperado")
        if not active:
            verify(db, key)
    return counts
