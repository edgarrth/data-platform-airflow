"""Prueba de interoperabilidad local de tipos financieros. Sin acceso a datos externos."""

from decimal import Decimal
from importlib.metadata import version

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from scripts.evidence import ROOT, record


@pytest.mark.integration
def test_decimal_roundtrip(tmp_path):
    """Comprueba precisión, signo y separación de monedas al leer Parquet."""
    source = pa.table(
        {
            "currency": ["PEN", "USD", "PEN", "USD"],
            "amount": pa.array(
                [Decimal("99.99"), Decimal("10.01"), Decimal("-0.01"), Decimal("-10.00")],
                type=pa.decimal128(18, 2),
            ),
        }
    )
    path = tmp_path / "adjustments.parquet"
    pq.write_table(source, path)
    with duckdb.connect(config={"threads": 2, "memory_limit": "512MB"}) as db:
        actual = db.execute(
            """
            SELECT currency, SUM(amount) FROM read_parquet(?)
            GROUP BY currency ORDER BY currency
        """,
            [str(path)],
        ).fetchall()
    assert actual == [("PEN", Decimal("99.98")), ("USD", Decimal("0.01"))]
    evidence = record(
        "smoke-parquet",
        {
            "scope": "local_decimal_parquet",
            "status": "PASS",
            "versions": {p: version(p) for p in ("pyarrow", "duckdb")},
            "rows": source.num_rows,
            "totals": {currency: str(total) for currency, total in actual},
        },
    )
    print(evidence.relative_to(ROOT))
