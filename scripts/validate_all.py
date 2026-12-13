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

from scripts import initial_windows, mongo_checks, reporting_checks, settlement_checks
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


def missing_evidence_test(folder, mode, candidate):
    """AT-63. Retirar una prueba en una copia privada sin tocar el resultado real."""
    case = "AT-54"
    if verify(folder, case, mode, candidate)[0] != "PASS":
        return {"status": "BLOCKED", "case": case}
    with TemporaryDirectory(prefix="edep-missing-") as tmp:
        copied = Path(tmp) / mode
        copied.mkdir()
        original = folder / mode
        index = case + ".json"
        shutil.copyfile(original / index, copied / index)
        proofs = json.loads((copied / index).read_text())["evidence"]
        for name in proofs:
            target = copied / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(original / name, target)
        if verify(copied.parent, case, mode, candidate)[0] != "PASS":
            return {"status": "FAILED", "case": case}
        name = next(iter(proofs))
        (copied / name).unlink()
        detected, reason = verify(copied.parent, case, mode, candidate)
        return {
            "status": "PASS" if detected == "FAILED" else "FAILED",
            "case": case,
            "removed": name,
            "reason": reason,
        }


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
        missing = missing_evidence_test(folder, mode, candidate)
        if (
            missing["status"] != "PASS"
            or not runtime.is_file()
            or not all(v == "PASS" for v in child.values())
        ):
            complete = False
        proof = folder / mode / "controller.json"
        proof.write_text(
            json.dumps(
                dict(mode=mode, candidate=candidate, children=child, missing_evidence=missing),
                indent=2,
            )
        )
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


def runtime_receipts(run, folder, mode, candidate):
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
    baseline = dest / "reporting.json"
    for case, passed in reporting_checks.evaluate(json.loads(baseline.read_text())).items():
        receipt(
            folder,
            mode,
            case,
            candidate,
            [*proofs, baseline],
            "PASS" if passed else "FAILED",
        )
    mongo = dest / "mongo.json"
    bronze = dest / "bronze.json"
    audit = json.loads(mongo.read_text())
    seed = json.loads((dest / "ready.json").read_text())["seed"]
    valid = "error" not in audit and mongo_checks.covered(
        audit, seed, json.loads(bronze.read_text())
    )
    receipt(
        folder, mode, "AT-179", candidate, [*proofs, mongo, bronze], "PASS" if valid else "FAILED"
    )
    financial_receipts(folder, mode, candidate, dest, proofs, result["project"])


def financial_receipts(folder, mode, candidate, dest, proofs, project):
    financial = dest / "financial.json"
    summary = json.loads(financial.read_text())
    demos = sorted((dest / "checks/G0").glob("*/airflow-demo.json"))
    status = validate_report(summary, mode, project, demos)
    if status == "PASS":
        (windows,) = (dest / "checks/G0").glob("*/initial-windows.json")
        coverage = json.loads(windows.read_text())
        seed = json.loads((dest / "ready.json").read_text())["seed"]
        if coverage["status"] != "PASS" or initial_windows.pending(coverage["windows"], seed):
            raise ValueError("Faltan ventanas iniciales")
        demos.append(windows)
        restored = dest / "semantic-access.json"
        access = json.loads(restored.read_text())
        valid = (
            access.get("views") == summary["checks"]["views"]
            and access.get("denial") == {"role": "semantic_reader", "denied": "42501"}
            and access.get("before") == access.get("after")
            and access.get("after", {}).get("release") == summary["checks"]["semantic"]
        )
        receipt(
            folder,
            mode,
            "FT-20",
            candidate,
            [*proofs, financial, restored],
            "PASS" if valid else "FAILED",
        )
        audit = dest / "settlements.json"
        details = json.loads(audit.read_text())
        receipt(
            folder,
            mode,
            "AT-184",
            candidate,
            [*proofs, financial, audit, *demos],
            "PASS"
            if settlement_checks.covered(details)
            and details["quality"]["release"] == summary["checks"]["gold"]
            else "FAILED",
        )
    for case in CASES:
        receipt(folder, mode, case, candidate, [*proofs, financial, *demos], status)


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
        # Verificar el supervisor de host antes de ocupar los puertos con Compose.
        for mode in reversed(MODES):
            try:
                run = trial(mode, ingestion=True, financial=True)
                runtime_receipts(run, folder, mode, candidate)
            except (
                OSError,
                ValueError,
                RuntimeError,
                KeyError,
                TypeError,
                subprocess.SubprocessError,
            ) as exc:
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
