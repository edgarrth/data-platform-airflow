"""Contraste entre casos de aceptación AT/FT y evidencia independiente del candidato."""

import argparse
import hashlib
import json
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4
from xml.etree import ElementTree as ET

from scripts.acceptance import load_matrix
from scripts.evidence import ROOT
from scripts.preflight import query
from scripts.status import COMPOSE

MODES = ("compose", "host")


def checksum(path):
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def verify(folder, case, mode, candidate):
    path = folder / mode / (case + ".json")
    if path.parent.is_symlink() or path.is_symlink():
        return "FAILED", "Referencia indirecta de resultado"
    if not path.is_file():
        return "NOT_RUN", "Falta resultado de la suite integral"
    try:
        row = json.loads(path.read_bytes())
    except (OSError, ValueError):
        return "FAILED", "Resultado ilegible"
    if not isinstance(row, dict) or (row.get("mode"), row.get("id"), row.get("candidate")) != (
        mode,
        case,
        candidate,
    ):
        return "FAILED", "Resultado de otro caso, modalidad o candidato"
    if row.get("status") in ("FAILED", "NOT_RUN", "BLOCKED"):
        return row["status"], "Consultar evidencia del caso"
    if (
        row.get("status") != "PASS"
        or not isinstance(row.get("evidence"), dict)
        or not row["evidence"]
    ):
        return "FAILED", "Estado o evidencia inválidos"
    for name, sha in row["evidence"].items():
        if not name or Path(name).is_absolute() or ".." in Path(name).parts or "\x00" in name:
            return "FAILED", "Ruta inválida de evidencia"
        proof = path.parent / name
        if (
            proof.resolve() != path.parent.resolve() / name
            or proof.is_symlink()
            or not proof.is_file()
            or proof.stat().st_size == 0
            or proof.resolve() == path.resolve()
            or checksum(proof) != sha
        ):
            return "FAILED", "Prueba ausente o checksum incorrecto"
    return "PASS", "Evidencia verificada"


def report(folder, rows, *, interrupted=False):
    folder.parent.mkdir(parents=True, exist_ok=True)
    if folder.exists():
        raise FileExistsError(folder)
    counts = Counter(row["status"] for row in rows)
    complete = not interrupted and counts["PASS"] == len(rows) == 562
    state = "INTERRUPTED" if interrupted else "PASS" if complete else "INCOMPLETE"
    suite = ET.Element(
        "testsuite",
        name="G6",
        tests=str(len(rows)),
        failures=str(counts["FAILED"]),
        skipped=str(counts["NOT_RUN"] + counts["BLOCKED"]),
    )
    props = ET.SubElement(suite, "properties")
    ET.SubElement(props, "property", name="edep.status", value=state)
    for row in rows:
        case = ET.SubElement(suite, "testcase", classname=row["mode"], name=row["id"])
        if row["status"] != "PASS":
            ET.SubElement(
                case,
                "failure" if row["status"] == "FAILED" else "skipped",
                message=row["reason"],
                type=row["status"],
            )
    with TemporaryDirectory(prefix=".acceptance-", dir=folder.parent) as private:
        prepared = Path(private) / folder.name
        prepared.mkdir()
        ET.ElementTree(suite).write(
            prepared / "acceptance.xml", encoding="utf-8", xml_declaration=True
        )
        (prepared / "acceptance.json").write_text(
            json.dumps(
                dict(status=state, counts=counts, results=rows), indent=2, ensure_ascii=False
            )
            + "\n"
        )
        prepared.rename(folder)
    print(folder.relative_to(ROOT), dict(counts))
    return complete


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--evidence", type=Path, help="Resultados de los dos modos del mismo candidato"
    )
    args = parser.parse_args()
    path = ROOT / "artifacts/release/edep-airflow-poc-0.1.0-candidate.zip"
    candidate = checksum(path)
    run = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid4().hex
    folder = ROOT / "artifacts/evidence/G6" / run
    block = None
    if not args.evidence:
        services = query(*COMPOSE, "ps", "--status", "running", "--services")
        if services is None:
            block = "No se pudo comprobar el estado de Compose"
        elif services:
            block = f"Hay {len(services.splitlines())} servicios de desarrollo activos. La suite integral requiere aislamiento."
    rows = []
    for spec in load_matrix():
        for mode in MODES:
            status, reason = (
                ("BLOCKED", block)
                if block
                else verify(args.evidence or folder, spec["id"], mode, candidate)
            )
            rows.append(
                dict(
                    id=spec["id"],
                    mode=mode,
                    candidate=candidate,
                    first_check=spec["first_check"],
                    status=status,
                    reason=reason,
                )
            )
    if not report(folder, rows):
        raise SystemExit(block or "Faltan resultados de aceptación verificados")


if __name__ == "__main__":
    main()
