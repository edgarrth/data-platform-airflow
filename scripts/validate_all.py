"""Controlador externo de G6. No infiere cobertura funcional de un arranque correcto."""

import argparse
import json
import shutil
import subprocess
from collections import defaultdict
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from uuid import uuid4
from xml.etree import ElementTree

from scripts import (
    format_checks,
    initial_windows,
    insights_checks,
    mongo_checks,
    reporting_checks,
    risk_trial,
    settlement_checks,
)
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
    observed = json.loads(baseline.read_text())
    (provisioning,) = (dest / "checks/G0").glob("*/provisioning.json")
    observed["datasource_identity"] = json.loads(provisioning.read_text()).get(
        "datasource_identity"
    )
    for case, passed in reporting_checks.evaluate(observed).items():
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
    formats = dest / "formats.json"
    report = json.loads(formats.read_text())
    outcomes = (
        dict.fromkeys(("FT-16", "FT-17", "FT-18", "AT-23", "AT-24"), False)
        if "error" in report
        else format_checks.evaluate(report)
    )
    try:
        outcomes["AT-25"] = (
            outcomes["FT-16"] and outcomes["FT-17"] and format_checks.equivalent(report)
        )
    except (KeyError, TypeError, ValueError):
        outcomes["AT-25"] = False
    try:
        outcomes["AT-26"] = (
            outcomes["FT-16"] and outcomes["FT-17"] and format_checks.protected(report)
        )
    except (KeyError, TypeError, ValueError):
        outcomes["AT-26"] = False
    for case, passed in outcomes.items():
        receipt(folder, mode, case, candidate, [*proofs, formats], "PASS" if passed else "FAILED")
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
        separate = dest / "independent.json"
        extra = json.loads(separate.read_text())
        semantic = extra.get("semantic", {})
        if (
            semantic.get("status") != "PASS"
            or semantic.get("release") != summary["checks"]["semantic"]
        ):
            status = "FAILED"
        demos.append(separate)
        risk_receipts(
            folder, mode, candidate, dest, [*proofs, financial, *demos], summary["checks"]["gold"]
        )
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
        native = dest / "insights.json"
        receipt(
            folder,
            mode,
            "AT-148",
            candidate,
            [*proofs, financial, native, *demos],
            "PASS" if insights_checks.covered(json.loads(native.read_text())) else "FAILED",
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


def fixture_checks(path):
    if not path.is_file():
        return False
    try:
        report = ElementTree.parse(path)
    except ElementTree.ParseError:
        return False
    tests = report.findall(".//testcase")
    names = {t.attrib.get("name", "") for t in tests}
    return (
        not any(report.findall(".//" + k) for k in ("skipped", "failure", "error"))
        and {
            "test_independent_oracle_and_calibration_edges",
            "test_metrics_and_invalid_scores",
            "test_embargo_and_coverage",
        }
        <= names
        and len([n for n in names if n.startswith("test_insufficient[")]) >= 4
    )


def risk_receipts(folder, mode, candidate, dest, proofs, gold):
    history = dest / "risk.json"
    data = json.loads(history.read_text())
    checks = dest / "checks/G0"
    graphs = sorted(checks.glob("*/dag-graph.json"))
    catalog = sorted(checks.glob("*/catalog-bindings.json"))
    inventory = sorted(checks.glob("*/governance-inventory.json"))
    assets = [*proofs, history, *graphs, *catalog, *inventory]
    valid = False
    if data.get("governance") and graphs and len(catalog) == len(inventory) == 1:
        audit = json.loads(catalog[0].read_text())
        dama = json.loads(inventory[0].read_text())
        valid = bool(
            audit["status"] == dama["status"] == "PASS"
            and len({r["area"] for r in dama["rows"]}) == 11
            and all(r["columns"] and r["contract"] and r["task"] for r in dama["rows"])
            and not audit["missing"]
            and not audit["errors"]
            and audit["counts"]["assets"] == len(audit["expected"]) == 45
            and audit["counts"]["edges"] >= 47
        )
    receipt(folder, mode, "AT-155", candidate, assets, "PASS" if valid else "FAILED")
    runs = defaultdict(set)
    for path in checks.glob("*/airflow-demo.json"):
        demo = json.loads(path.read_text())
        for name, info in demo["dags"].items():
            if info["state"] == "success" and info["run_type"] == "manual":
                runs[name].add(info["dag_run_id"])
    manual = bool(graphs) and all(
        entry["dag"] == name and entry["schedule"] is None
        for path in graphs
        for code, name in zip(("M02", "M03", "M04"), risk_trial.TRAINING, strict=True)
        for entry in [json.loads(path.read_text())["dags"][code]]
    )
    try:
        trained = (
            manual
            and all(len(runs[name]) == 2 for name in risk_trial.TRAINING)
            and risk_trial.reproducible(data, gold)
        )
    except (ValueError, KeyError, TypeError):
        trained = False
    receipt(folder, mode, "AT-104", candidate, assets, "PASS" if trained else "FAILED")
    verified = data.get("verified", {})
    fixtures = dest / "ml-fixtures.xml"
    if fixtures.is_file():
        assets.append(fixtures)
    matched = bool(
        fixture_checks(fixtures)
        and data.get("null_projection") is True
        and trained
        and len(verified) == 6
        and all(
            verified.get(t["candidate"])
            == dict(family=t["family"], count=t["metrics"]["count"], bins=10)
            for t in data["trials"]
        )
    )
    receipt(folder, mode, "AT-110", candidate, assets, "PASS" if matched else "FAILED")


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
