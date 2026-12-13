import json

from scripts.qualification import checksum, verify


def test_qualification_requires_exact_mode_and_hash(tmp_path):
    folder = tmp_path / "compose"
    folder.mkdir()
    proof = folder / "observation.txt"
    proof.write_text("controlled fixture")
    row = dict(
        id="AT-01",
        mode="compose",
        candidate="v1",
        status="PASS",
        evidence={proof.name: checksum(proof)},
    )
    (folder / "AT-01.json").write_text(json.dumps(row))
    assert verify(tmp_path, "AT-01", "compose", "v1")[0] == "PASS"
    assert verify(tmp_path, "AT-01", "host", "v1")[0] == "NOT_RUN"
    assert verify(tmp_path, "AT-01", "compose", "v2")[0] == "FAILED"
    proof.write_text("different")
    assert verify(tmp_path, "AT-01", "compose", "v1")[0] == "FAILED"


def test_invalid_results_are_not_skipped(tmp_path):
    folder = tmp_path / "host"
    folder.mkdir()
    path = folder / "AT-01.json"
    for content in (b"{", b"[]", b"null", b"{}"):
        path.write_bytes(content)
        assert verify(tmp_path, "AT-01", "host", "v1")[0] == "FAILED"
    outside = tmp_path / "outside"
    outside.write_text("data")
    (folder / "alias").symlink_to(outside)
    (folder / "empty").touch()
    for name in ("alias", "../outside", str(outside), "empty"):
        proof = folder / name
        row = dict(
            mode="host", id="AT-01", candidate="v1", status="PASS", evidence={name: checksum(proof)}
        )
        path.write_text(json.dumps(row))
        assert verify(tmp_path, "AT-01", "host", "v1")[0] == "FAILED"
