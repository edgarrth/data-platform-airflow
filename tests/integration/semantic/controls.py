"""Contratos negativos del harness y del exportador. Sin servicios externos."""

import gzip
import io
from datetime import date
from decimal import Decimal

import pytest
from pe.axiz.pipelines.jobs.python.processing.delivery import Conflict, encode, matches, transfer
from pe.axiz.pipelines.jobs.python.semantic.engine import (
    ALL_METRICS,
    Intent,
    compile,
    default_grain,
)
from pe.axiz.pipelines.jobs.python.semantic.guard import check

BASE = " FROM semantic.payment_activity "
ROLE = "semantic_reader"
DATES = date(2026, 1, 1), date(2026, 1, 31), "current"


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT *" + BASE + "LIMIT 5",
        "SELECT customer_id" + BASE + "LIMIT 5",
        "SELECT merchant_id FROM semantic_candidate.payment_activity LIMIT 5",
        "SELECT merchant_id FROM gold_store.projection LIMIT 5",
        "SELECT pg_sleep(1)" + BASE + "LIMIT 5",
        "SELECT merchant_id" + BASE + "LIMIT 5; SELECT 1",
        "SELECT merchant_id" + BASE + "LIMIT 5 FOR UPDATE",
        "SELECT merchant_id INTO temp result" + BASE + "LIMIT 5",
        "SELECT (SELECT 1)" + BASE + "LIMIT 1",
        "SELECT merchant_id" + BASE + "LIMIT 1001",
        "SELECT merchant_id" + BASE + "LIMIT ALL",
        "WITH x AS (DELETE FROM t RETURNING 1) SELECT merchant_id" + BASE + "LIMIT 2",
        "SELECT merchant_id" + BASE + "ORDER BY pg_sleep(1) LIMIT 1",
        "SELECT merchant_id" + BASE + "WHERE currency::text='CAPTURED' LIMIT 1",
        "SELECT public.sum(captured_amount)" + BASE + "LIMIT 1",
        "SELECT merchant_id" + BASE + "ORDER BY merchant_id USING OPERATOR(public.<) LIMIT 1",
        "SELECT merchant_id" + BASE + "LIMIT 5\\x00",
        "SELECT merchant_id" + BASE + "LIMIT 5\x00",
    ],
)
def test_denied(sql):
    with pytest.raises(ValueError):
        check(sql)


@pytest.mark.parametrize("metric", ALL_METRICS)
def test_guard(metric):
    query = Intent(metric, *DATES, default_grain(metric))
    sql, args = compile(query, ROLE)
    assert check(sql) == ALL_METRICS[metric][0]
    assert str(args[0]) not in sql and "$1" in sql
    with pytest.raises(PermissionError):
        compile(query, "anonymous")
    with pytest.raises(ValueError):
        compile(Intent(metric, *DATES, ("card_id",), currency="USD"), ROLE)


@pytest.mark.parametrize(
    ("intent", "code"),
    [
        (Intent("sales", *DATES), "AMBIGUOUS_TERM"),
        (Intent("average_ticket", *DATES, ()), "AMBIGUOUS_CURRENCY"),
        (Intent("chargeback_rate", *DATES, limit=True), "INVALID_PARAMETER"),
        (Intent("average_ticket", *DATES, limit=1001), "QUERY_BUDGET_EXCEEDED"),
        (Intent("merchant_volume_rank", *DATES), "UNSUPPORTED_GRAIN"),
        (Intent("new", *DATES), "UNKNOWN_METRIC"),
        (Intent("active_merchants", *DATES, currency="PEN;"), "INVALID_PARAMETER"),
    ],
)
def test_intent(intent, code):
    with pytest.raises(ValueError, match=code):
        compile(intent, ROLE)


def test_archive():
    import hashlib
    from types import SimpleNamespace

    row = (
        "s1",
        DATES[0],
        "merchant",
        "PEN",
        Decimal("100.00"),
        Decimal("3.00"),
        Decimal("0.20"),
        Decimal("97.20"),
        "SYN-ACCT-********",
    )
    a = io.BytesIO()
    b = io.BytesIO()
    assert encode([row], a) == encode([row], b) == 1
    body = a.getvalue()
    assert body == b.getvalue()
    assert gzip.decompress(body).count(b"\n") == 2
    with pytest.raises(ValueError):
        encode([(*row[:-1], "invalid")], io.BytesIO())
    remote = SimpleNamespace(
        lstat=lambda path: SimpleNamespace(st_size=len(body)),
        open=lambda path, mode: io.BytesIO(body),
    )
    sha = hashlib.sha256(body).digest()
    assert transfer(None, remote, ("object", "/outbound/x", len(body), sha, 1)) == "RECOVERED"
    with pytest.raises(Conflict):
        matches(remote, "/outbound/x", len(body), b"x" * 32)
