"""Controles del candidato antes de cualquier envío a Spark o publicación."""

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from io import BytesIO

import pytest
import tink
from pe.axiz.data_engineering.security.crypto import (
    FieldContext,
    RawContext,
    decrypt_sensitive_field,
    encrypt_raw_stream,
)
from pe.axiz.pipelines.jobs.python.processing.quality import (
    Link,
    Reference,
    approved,
    delivery,
    evaluate,
    load_rules,
)
from pe.axiz.pipelines.jobs.python.processing.secure_csv import read_candidate
from pe.axiz.simulators.generator.settlements import scenario, source_csv
from tink import aead, streaming_aead

from scripts.evidence import ROOT

DAY = date(2026, 1, 1)
CATALOG = ROOT / "pipelines/quality/dimensions/settlements_six.yaml"
RAW = RawContext(
    capture_id="capture",
    source_id="sftp_settlements",
    contract_version="2",
    profile_version="1",
    keyset_version="v0001",
)
ORACLE = {
    "s1": Reference(Decimal("102"), Decimal("2"), Decimal("110"), "PEN"),
    "s2": Reference(Decimal("204"), Decimal("4"), Decimal("200"), "PEN"),
}
LINKS = {"s1": [Link("t1", "PEN", Decimal("10"))], "s2": [Link("t2", "PEN", Decimal("0"))]}


class Keys:
    def __init__(self):
        aead.register()
        streaming_aead.register()
        self.stream = tink.new_keyset_handle(
            streaming_aead.streaming_aead_key_templates.AES256_GCM_HKDF_1MB
        ).primitive(streaming_aead.StreamingAead)
        self.cipher = tink.new_keyset_handle(aead.aead_key_templates.AES256_GCM).primitive(
            aead.Aead
        )

    def raw(self, ctx):
        return self.stream

    def field(self, ctx):
        return self.cipher


@pytest.fixture
def capture(tmp_path):
    keys = Keys()

    def read(data, *, truncate=False):
        with (tmp_path / "cipher").open("wb") as out:
            original = encrypt_raw_stream(
                BytesIO(data), out, RAW, keys.raw(RAW), expected_size=len(data), max_bytes=4 * 2**20
            )
        ciphertext = (tmp_path / "cipher").read_bytes()
        return read_candidate(
            BytesIO(ciphertext[:-1] if truncate else ciphertext), RAW, original, keys, "v0001"
        )

    return read, keys


def scores(candidate):
    return {
        r.rule["metric"]: r for r in evaluate(load_rules(CATALOG), candidate, ORACLE, LINKS, DAY)
    }


def test_baseline(capture):
    read, keys = capture
    candidate = read(source_csv(scenario(), DAY))
    results = scores(candidate)
    assert approved(list(results.values()))
    assert {r.status for r in results.values()} == {"PASS"}
    assert results["mismatches"].measure.details["net_by_currency"] == {"PEN": "310.00"}
    first = candidate.records[0]
    assert first.beneficiary_account_masked == "SYN-ACCT-********"
    ctx = FieldContext(
        record_id="s1",
        record_version="capture",
        profile_version="1",
        contract_version="2",
        keyset_version="v0001",
    )
    assert (
        decrypt_sensitive_field(first.beneficiary_account_ciphertext, ctx, keys.field(ctx))
        == scenario()["s1"].account
    )


@pytest.mark.parametrize(
    ("changes", "failed"),
    [
        ({"gross_amount": "103.00", "net_amount": "111.00"}, "mismatches"),
        ({"beneficiary_account_ref": ""}, "missing_cells"),
        ({"net_amount": "109.00"}, "violations"),
        ({"beneficiary_account_ref": "secret-invalid"}, "invalid_values"),
        ({"currency": "XYZ"}, "invalid_values"),
        ({"gross_amount": "1e5"}, "invalid_values"),
        ({"business_date": "2025-12-31"}, "wrong_window"),
    ],
)
def test_isolated_defect(capture, changes, failed):
    read, _ = capture
    candidate = read(source_csv(scenario(), DAY, changes={"s1": changes}))
    results = scores(candidate)
    assert not approved(list(results.values()))
    assert results[failed].status == "FAIL"
    assert "secret-invalid" not in repr(candidate)
    if failed == "mismatches":
        assert results["violations"].status == "PASS"
    if failed == "missing_cells":
        assert candidate.records[0].beneficiary_account_ciphertext is None
    elif failed == "invalid_values":
        assert candidate.records[0].beneficiary_account_ciphertext
        assert results["missing_cells"].status == "PASS"
        if "gross_amount" in changes:
            assert results["mismatches"].status == "NOT_EVALUATED"


def test_duplicate_conflict_coverage(capture):
    read, _ = capture
    data = source_csv(scenario(), DAY)
    header, first, last = data.splitlines(keepends=True)
    repeat = scores(read(data + first))
    assert approved(list(repeat.values()))
    assert repeat["duplicate_excess"].status == "FAIL"
    assert repeat["mismatches"].measure.evaluated == 2
    conflict = scores(read(data + first.replace(b"110.00", b"109.00")))
    assert conflict["conflicting_ids"].status == "FAIL"
    assert not approved(list(conflict.values()))
    assert scores(read(header + last))["missing_keys"].measure.errors == 1
    empty = scores(read(header))
    assert empty["mismatches"].status == "NOT_EVALUATED"
    assert empty["missing_keys"].status == "FAIL"


def test_no_partial_output(capture):
    read, _ = capture
    header, first, _ = source_csv(scenario(), DAY).splitlines(keepends=True)
    data = header + first * 18000
    assert read(data).lines == 18000
    with pytest.raises((tink.TinkError, OSError, ValueError)):
        read(data, truncate=True)


def test_delivery_distinct_from_date():
    deadline = datetime(2026, 1, 2, tzinfo=UTC)
    assert delivery(deadline, deadline)
    assert not delivery(deadline + timedelta(seconds=1), deadline)
