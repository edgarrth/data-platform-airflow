"""Registro de resultados de mantenimiento."""

from psycopg.types.json import Jsonb


def record(db, process, run, result):
    db.execute(
        """INSERT INTO control.operation_report(process,run_id,results) VALUES(%s,%s,%s)
        ON CONFLICT(process,run_id) DO NOTHING""",
        (process, run, Jsonb(result)),
    )
    return db.execute(
        "SELECT results FROM control.operation_report WHERE process=%s AND run_id=%s",
        (process, run),
    ).fetchone()[0]
