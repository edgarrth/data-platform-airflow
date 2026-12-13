"""Ensayo aislado con el wheel del SDK, Tink real y material efímero sólo en tmpfs."""

import hashlib
import json
import os
import resource
import subprocess
import sys
from dataclasses import asdict, replace
from importlib.metadata import version as installed_version
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest
import tink
from pe.axiz.data_engineering.security.crypto import (
    FieldContext,
    Original,
    RawContext,
    encrypt_raw_stream,
    encrypt_sensitive_field,
    open_verified_raw,
)
from pe.axiz.data_engineering.security.crypto.keysets import KeyProvider, KeyUnavailable
from tink import aead, secret_key_access, streaming_aead

from scripts.evidence import ROOT, record

VERSIONS = ("v0001", "v0002")
COMMON = dict(profile_version="1", contract_version="2", keyset_version=VERSIONS[0])
RAW = RawContext(source_id="sftp_settlements", capture_id="c1", **COMMON)
FIELD = FieldContext(record_id="s1", record_version="1", **COMMON)


@pytest.fixture
def registry():
    aead.register()
    streaming_aead.register()
    templates = {
        "raw": streaming_aead.streaming_aead_key_templates.AES256_GCM_HKDF_1MB,
        "field": aead.aead_key_templates.AES256_GCM,
    }
    with TemporaryDirectory(dir="/dev/shm") as temp:
        mounts, approved = {}, {}
        for purpose, template in templates.items():
            folder = Path(temp) / purpose
            folder.mkdir(mode=0o700)
            mounts[purpose] = folder
            for version in VERSIONS:
                alias = "settlements_" + purpose
                handle = tink.new_keyset_handle(template)
                data = tink.json_proto_keyset_format.serialize(
                    handle, secret_key_access.TOKEN
                ).encode()
                path = folder / f"{alias}.{version}.tink.json"
                with os.fdopen(
                    os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb"
                ) as out:
                    out.write(data)
                approved[alias, version] = hashlib.sha256(data).digest()
        yield mounts, approved


def test_canonical_aad():
    assert RAW.aad() == (
        b'{"capture_id":"c1","contract_version":"2","dataset":"settlements","keyset_version":"v0001",'
        b'"profile_version":"1","purpose":"bronze_raw","source_id":"sftp_settlements"}'
    )
    assert FIELD.aad() == (
        b'{"contract_version":"2","dataset":"settlements","field":"beneficiary_account_ref",'
        b'"keyset_version":"v0001","profile_version":"1","purpose":"settlement_private_reference",'
        b'"record_id":"s1","record_version":"1"}'
    )
    with pytest.raises(ValueError):
        replace(FIELD, keyset_version="../raw")


def capture(data, key, folder, context=RAW):
    path = folder / (os.urandom(8).hex() + ".tink")
    with path.open("xb") as pending:
        original = encrypt_raw_stream(
            BytesIO(data), pending, context, key, expected_size=len(data), max_bytes=4 * 1024**2
        )
        assert pending.closed
    return path.read_bytes(), original


@pytest.mark.parametrize("size", [0, 1, 65536, 1048576, 3145729])
def test_fidelity_and_randomness(size, registry, tmp_path):
    data = os.urandom(size)
    key = KeyProvider(*registry).raw(RAW)
    ciphertext, original = capture(data, key, tmp_path)
    assert original == Original(size, hashlib.sha256(data).digest())
    assert hashlib.sha256(ciphertext).digest() != original.sha256
    assert capture(data, key, tmp_path)[0] != ciphertext
    chunks = []
    source = BytesIO(ciphertext)
    open_verified_raw(source, RAW, key, original=original, stage_private=chunks.append)
    assert source.closed
    assert all(len(chunk) <= 65536 for chunk in chunks)
    assert b"".join(chunks) == data


@pytest.mark.parametrize("fault", ["truncated", "last_byte", "aad", "digest", "different_key"])
def test_partial_candidate_never_committed(fault, registry, tmp_path):
    worker = KeyProvider(*registry)
    key = worker.raw(RAW)
    ciphertext, original = capture(b"x" * (2 * 1024**2 + 100), key, tmp_path)
    context = RAW
    if fault == "truncated":
        ciphertext = ciphertext[:-1]
    elif fault == "last_byte":
        ciphertext = ciphertext[:-1] + bytes([ciphertext[-1] ^ 1])
    elif fault == "aad":
        context = replace(RAW, capture_id="c2")
    elif fault == "digest":
        original = replace(original, sha256=bytes(32))
    else:
        key = worker.raw(replace(RAW, keyset_version=VERSIONS[1]))
    pending = []
    source = BytesIO(ciphertext)
    error = ValueError if fault == "digest" else tink.TinkError
    with pytest.raises(error):
        open_verified_raw(source, context, key, original=original, stage_private=pending.append)
    assert source.closed
    if fault in {"last_byte", "truncated"}:
        assert pending
    elif fault in {"aad", "different_key"}:
        assert not pending


def test_close_failure_blocks_manifest(registry):
    class BrokenUpload(BytesIO):
        def close(self):
            super().close()
            raise OSError("upload")

    with pytest.raises(tink.TinkError, match="OSError: upload"):
        encrypt_raw_stream(
            BytesIO(b"abc"),
            BrokenUpload(),
            RAW,
            KeyProvider(*registry).raw(RAW),
            expected_size=3,
            max_bytes=3,
        )


def test_worker_and_field_only_reader_after_rotation(registry):
    mounts, approved = registry
    worker = KeyProvider(mounts, approved)
    rows = []
    for version in VERSIONS:
        context = replace(FIELD, keyset_version=version)
        value = "SYN-ACCT-" + os.urandom(4).hex()
        ciphertext = encrypt_sensitive_field(value, context, worker.field(context))
        assert ciphertext != encrypt_sensitive_field(value, context, worker.field(context))
        rows.append((asdict(context), hashlib.sha256(value.encode()).hexdigest(), ciphertext.hex()))
    request = {
        "mount": str(mounts["field"]),
        "approved": {
            ver: digest.hex()
            for (alias, ver), digest in approved.items()
            if alias == "settlements_field"
        },
        "raw_context": asdict(RAW),
        "rows": rows,
    }
    preview = subprocess.run(
        [os.environ["PREVIEW_PYTHON"], "-I", str(Path(__file__).with_name("field_reader.py"))],
        input=json.dumps(request),
        text=True,
        capture_output=True,
        check=True,
        timeout=15,
        env={"LANG": "C.UTF-8"},
    )
    report = json.loads(preview.stdout)
    assert report["verified"] == list(VERSIONS)
    assert report["tink"] == installed_version("tink")
    record(
        "tink-rotation",
        {
            "scope": "local_worker_and_field_reader",
            "status": "PASS",
            "worker_airflow": installed_version("apache-airflow"),
            "reader": report,
            "sdk_sha256": hashlib.sha256(
                (
                    ROOT / "artifacts/wheels/axiz_data_engineering-0.1.0-py3-none-any.whl"
                ).read_bytes()
            ).hexdigest(),
        },
    )


def test_large_stream(registry, tmp_path):
    size = 64 * 1024**2
    path = tmp_path / "pending.tink"
    ctx = replace(RAW, keyset_version=VERSIONS[1])
    worker = KeyProvider(*registry)
    key = worker.raw(ctx)
    count = 0
    largest = 0

    def measure(chunk):
        nonlocal count, largest
        count += len(chunk)
        largest = max(largest, len(chunk))

    class Source:
        remaining = size

        def read(self, limit):
            assert 0 < limit <= 65536
            data = os.urandom(min(limit, self.remaining))
            self.remaining -= len(data)
            return data

    with path.open("xb") as target:
        original = encrypt_raw_stream(
            Source(), target, ctx, key, expected_size=size, max_bytes=size
        )
    with path.open("rb") as encrypted:
        open_verified_raw(encrypted, ctx, worker.raw(ctx), original=original, stage_private=measure)
    assert count == size
    assert largest <= 65536
    with path.open("rb") as encrypted:
        stored_hash = hashlib.file_digest(encrypted, "sha256").hexdigest()
    assert stored_hash != original.sha256.hex()
    record(
        "tink-stream",
        {
            "scope": "synthetic_local_stream",
            "status": "PASS",
            "python": sys.version.split()[0],
            "tink": installed_version("tink"),
            "sdk": installed_version("axiz-data-engineering"),
            "lock_sha256": hashlib.sha256(
                (ROOT / "locks/requirements-security.lock").read_bytes()
            ).hexdigest(),
            "original_bytes_verified": count,
            "max_callback_bytes": largest,
            "ciphertext_bytes": path.stat().st_size,
            "ciphertext_sha256": stored_hash,
            "pytest_process_peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        },
    )


@pytest.mark.parametrize("fault", ["missing", "replacement", "mode", "link", "unregistered"])
def test_key_loss_never_regenerates(registry, fault):
    mounts, approved = registry
    path = mounts["field"] / "settlements_field.v0001.tink.json"
    if fault == "missing":
        path.unlink()
    elif fault == "replacement":
        path.write_bytes((path.parent / "settlements_field.v0002.tink.json").read_bytes())
    elif fault == "mode":
        path.chmod(0o640)
    elif fault == "link":
        path.rename(path.parent / "original")
        path.symlink_to("original")
    else:
        approved.clear()
    with pytest.raises(KeyUnavailable):
        KeyProvider(mounts, approved).field(FIELD)
    if fault == "missing":
        assert not path.exists()
