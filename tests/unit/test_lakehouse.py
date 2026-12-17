"""Integridad de las dependencias locales antes de abrir el catálogo."""

import hashlib

import pytest

from scripts.lakehouse import dependencies as deps


@pytest.fixture
def catalog(tmp_path, monkeypatch):
    jars = tmp_path / "jars.lock"
    extensions = tmp_path / "duckdb.lock"
    monkeypatch.setattr(deps, "ROOT", tmp_path)
    monkeypatch.setattr(deps, "JARS", jars)
    monkeypatch.setattr(deps, "EXTENSIONS", extensions)
    binary = tmp_path / "artifacts/jars/runtime.jar"
    binary.parent.mkdir(parents=True)
    binary.write_bytes(b"test-runtime")
    jars.write_text(
        f"iceberg runtime.jar {deps.checksum(binary)} https://repo.maven.apache.org/maven2/runtime.jar\n"
    )
    extensions.write_text("")
    return binary


def test_modified_jar_blocks_start(catalog):
    deps.ensure()
    catalog.write_bytes(b"different")
    with pytest.raises(ValueError, match="alterada"):
        deps.ensure()


def test_unavailable_artifact_blocks_offline(catalog):
    catalog.unlink()
    with pytest.raises(ValueError, match="ausente"):
        deps.ensure()


def test_escape_rejected(catalog):
    deps.EXTENSIONS.write_text(f"{deps.checksum(catalog)} ../../other\n")
    with pytest.raises(ValueError, match="fuera"):
        deps.ensure()


def test_unapproved_download_location(tmp_path):
    with pytest.raises(ValueError, match="Origen"):
        deps.fetch(
            tmp_path / "binary", hashlib.sha256(b"file").hexdigest(), "https://example.com/file"
        )


def test_unverified_extension_cannot_enter_runtime(tmp_path, monkeypatch):
    import sys
    from contextlib import nullcontext
    from pathlib import Path
    from types import SimpleNamespace

    monkeypatch.setattr(deps, "ROOT", tmp_path)
    path = tmp_path / "artifacts/duckdb/v2.0.1/linux_amd64/avro.duckdb_extension"

    def connect(_dsn, config):
        assert not config["allow_unsigned_extensions"]

        def install(name):
            assert name == "avro"
            installed = Path(config["extension_directory"]) / path.relative_to(
                tmp_path / "artifacts/duckdb"
            )
            installed.parent.mkdir(parents=True)
            installed.write_bytes(b"verified")

        return nullcontext(SimpleNamespace(install_extension=install))

    monkeypatch.setitem(
        sys.modules, "duckdb", SimpleNamespace(__version__="2.0.1", connect=connect)
    )
    with pytest.raises(ValueError, match="SHA-256"):
        deps.install_extension(path, "0" * 64)
    assert not path.exists()
    deps.install_extension(path, hashlib.sha256(b"verified").hexdigest())
    assert path.read_bytes() == b"verified"


@pytest.mark.parametrize("failure", ["cold", "unavailable", "denied"])
def test_polaris_bootstrap_only_retries_timeouts(monkeypatch, failure):
    from unittest.mock import Mock

    import requests

    from scripts.lakehouse import catalog

    response = Mock()
    response.json.return_value = {"access_token": "fixture"}
    call = Mock(side_effect=[requests.ReadTimeout(), response])
    monkeypatch.setattr(catalog.requests, "post", call)
    client = {"clientId": "fixture", "clientSecret": "fixture"}
    if failure == "denied":
        response.raise_for_status.side_effect = requests.HTTPError()
        call.side_effect = [response]
        with pytest.raises(requests.HTTPError):
            catalog.token(client)
        assert call.call_count == 1
        return
    if failure == "unavailable":
        call.side_effect = requests.ConnectTimeout()
        with pytest.raises(requests.ConnectTimeout):
            catalog.token(client)
    else:
        assert catalog.token(client) == "fixture"
    assert [attempt.kwargs["timeout"] for attempt in call.call_args_list] == [(5, 15), (5, 30)]
