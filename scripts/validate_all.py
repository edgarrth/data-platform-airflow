"""Controlador externo de G6. No infiere cobertura funcional de un arranque correcto."""

import argparse
import json
import shutil
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from uuid import uuid4
from xml.etree import ElementTree

from scripts.acceptance import load_matrix
from scripts.evidence import ROOT
from scripts.financial_trial import CASES, validate_report
from scripts.isolated_compose import trial
from scripts.qualification import MODES, checksum, report, verify
from scripts.release import publish
from scripts.status import COMPOSE
from scripts.verify_candidate import unpack
from scripts.verify_candidate import verify as build_clean

CANDIDATE = ROOT / "artifacts/release/edep-airflow-poc-0.1.0-candidate.zip"


def receipt(folder, mode, case, candidate, proofs, status="PASS"):
    dest = folder / mode
    dest.mkdir(exist_ok=True)
    files = {p.relative_to(dest).as_posix(): checksum(p) for p in proofs}
    with (dest / (case + ".json")).open("x") as result:
        json.dump(
            dict(id=case, mode=mode, candidate=candidate, evidence=files, status=status),
            result,
            indent=2,
        )


def verify_package(folder, candidate):
    with TemporaryDirectory(prefix="edep-clean-") as tmp:
        work = Path(tmp)
        if unpack(CANDIDATE, work) != candidate:
            raise ValueError("El candidato cambió")
        if sorted(p.relative_to(work).as_posix() for p in work.rglob("README.md")) != ["README.md"]:
            raise ValueError("El paquete necesita un README único")
        for item in [
            "simulators/src/pe/axiz/simulators/generator/baseline.py",
            "pipelines/config/processing_registry.yaml",
            "scripts/acceptance.py",
        ]:
            if not (work / item).is_file():
                raise ValueError("Falta " + item)
        info = build_clean(work)
        for mode in MODES:
            dest = folder / mode
            dest.mkdir()
            proofs = []
            for key in ("local", "analytics"):
                xml = dest / (key + ".xml")
                shutil.copyfile(work / "artifacts/reports" / xml.name, xml)
                suite = ElementTree.parse(xml)
                if not suite.findall(".//testcase") or any(
                    suite.findall(".//" + tag) for tag in ("failure", "error", "skipped")
                ):
                    raise RuntimeError("Pruebas del candidato incompletas")
                proofs.append(xml)
            proof = dest / "build.json"
            proof.write_text(json.dumps(dict(candidate=candidate, mode=mode, **info), indent=2))
            proofs.append(proof)
            receipt(folder, mode, "AT-54", candidate, proofs)
            receipt(folder, mode, "AT-65", candidate, proofs)


def evaluate(folder, candidate, block=None):
    rows = []
    for mode in MODES:
        for spec in load_matrix():
            case = spec["id"]
            status, reason = ("BLOCKED", block) if block else verify(folder, case, mode, candidate)
            rows.append(
                dict(
                    id=case,
                    mode=mode,
                    candidate=candidate,
                    first_check=spec["first_check"],
                    status=status,
                    reason=reason,
                )
            )
    return report(folder / "results", rows)


def close_controller(folder, candidate):
    matrix = load_matrix()
    complete = True
    for mode in MODES:
        child = {
            s["id"]: verify(folder, s["id"], mode, candidate)[0]
            for s in matrix
            if s["id"] not in ("AT-01", "AT-63")
        }
        runtime = folder / mode / "runtime/startup.json"
        if not runtime.is_file() or not all(v == "PASS" for v in child.values()):
            complete = False
        proof = folder / mode / "controller.json"
        proof.write_text(json.dumps(dict(mode=mode, candidate=candidate, children=child), indent=2))
    if complete:
        for mode in MODES:
            dest = folder / mode
            for case in ("AT-01", "AT-63"):
                receipt(
                    folder,
                    mode,
                    case,
                    candidate,
                    [dest / "controller.json", dest / "runtime/startup.json"],
                )
    else:
        for mode in MODES:
            receipt(folder, mode, "AT-63", candidate, [folder / mode / "controller.json"], "FAILED")


def main():
    start = monotonic()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", action="store_true")
    opts = parser.parse_args()
    folder = ROOT / "artifacts/evidence/G6" / ("suite-" + uuid4().hex)
    folder.mkdir(parents=True, mode=0o700)
    candidate = checksum(CANDIDATE)
    blocked = "El entorno de desarrollo debe estar detenido"
    try:
        if subprocess.check_output(
            [*COMPOSE, "ps", "--status", "running", "--services"], timeout=30
        ).strip():
            raise SystemExit(blocked)
        blocked = "Reconstrucción del ZIP incompleta"
        verify_package(folder, candidate)
        blocked = None
        for mode in MODES:
            try:
                run = trial(mode, ingestion=True, financial=True)
                result = json.loads((run / "startup.json").read_text())
                if result["candidate"] != candidate or result["status"] != "PASS":
                    raise ValueError("Ensayo ajeno al candidato")
                dest = folder / mode / "runtime"
                shutil.copytree(run, dest)
                proofs = [dest / "startup.json", dest / "ready.json"]
                for name in ("startup", "provisioning"):
                    (proof,) = (dest / "checks/G0").glob("*/" + name + ".json")
                    proofs.append(proof)
                receipt(folder, mode, "AT-89", candidate, proofs)
                financial = dest / "financial.json"
                summary = json.loads(financial.read_text())
                demos = sorted((dest / "checks/G0").glob("*/airflow-demo.json"))
                status = validate_report(summary, mode, result["project"], demos)
                for case in CASES:
                    receipt(folder, mode, case, candidate, [*proofs, financial, *demos], status)
            except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
                print("Falló la validación de", mode, type(exc).__name__, flush=True)
                receipt(folder, mode, "AT-01", candidate, [], "FAILED")
            if checksum(CANDIDATE) != candidate:
                blocked = "El candidato fue reemplazado durante la validación"
                break
    finally:
        if not blocked:
            close_controller(folder, candidate)
        passed = evaluate(folder, candidate, blocked)
    if not passed:
        raise SystemExit("G6 incompleta. Consultar acceptance.json y acceptance.xml")
    if opts.release:
        publish(folder, CANDIDATE, candidate, monotonic() - start)


if __name__ == "__main__":
    main()
