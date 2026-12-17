"""Controlador externo de G6. No infiere cobertura funcional de un arranque correcto."""

import argparse
import json
import shutil
import subprocess
from collections import defaultdict
from datetime import datetime
from decimal import Decimal
from itertools import pairwise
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
    pool_usage,
    reporting_checks,
    risk_trial,
    settlement_checks,
)
from scripts.acceptance import load_matrix
from scripts.evidence import ROOT
from scripts.financial_trial import CASES, validate_report
from scripts.isolated_compose import SCALES, TrialFailed, TrialInterrupted, trial, trial_signals
from scripts.qualification import MODES, checksum, report, verify
from scripts.release import publish
from scripts.status import COMPOSE
from scripts.verify_candidate import unpack
from scripts.verify_candidate import verify as build_clean

CANDIDATE = ROOT / "artifacts/release/edep-airflow-poc-0.1.0-candidate.zip"
MESH_SCENARIOS = (
    "mesh_clean_daily",
    "mesh_scheduled_incremental",
    "mesh_sftp_late_file",
    "mesh_kafka_window",
    "mesh_parallel_sources",
    "mesh_dependency_gate",
    "mesh_branch_and_quarantine",
    "mesh_retry_recovery",
    "mesh_terminal_failure",
    "mesh_deadline_and_missing_run",
    "mesh_manual_backfill",
    "mesh_governance_and_lab",
    "mesh_alert_delivery",
)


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
        info = build_clean(work, host_preflight=False)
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


def evaluate(folder, candidate, block=None, *, interrupted=False):
    rows = []
    for mode in MODES:
        for spec in load_matrix():
            case = spec["id"]
            status, reason = verify(folder, case, mode, candidate)
            if block and status == "NOT_RUN":
                status, reason = "BLOCKED", block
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
    return report(folder / "results", rows, interrupted=interrupted)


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


def cross_mode_receipts(folder, candidate):
    cases = ("AT-28", "sustained-load", *(f"AT-{number}" for number in range(66, 80)))
    outcomes = {
        mode: {case: verify(folder, case, mode, candidate)[0] for case in cases} for mode in MODES
    }
    states = {status for checks in outcomes.values() for status in checks.values()}
    comparisons = {}
    for mode in MODES:
        path = folder / mode / "runtime/financial.json"
        if not path.is_file():
            continue
        financial = json.loads(path.read_text())
        if financial["mode"] == mode and financial["status"] == "PASS":
            queries = financial["checks"]["queries"]["positive"]
            comparisons[mode] = {
                (row["start"], row["end"], row["metric"]): {
                    currency: Decimal(value) for currency, value in row["observed"].items()
                }
                for row in queries
            }
    matched = len(comparisons) == len(MODES) and comparisons["compose"] == comparisons["host"]
    if "FAILED" in states or (len(comparisons) == len(MODES) and not matched):
        status = "FAILED"
    elif states == {"PASS"} and matched:
        status = "PASS"
    else:
        status = "BLOCKED"
    for mode in MODES:
        path = folder / mode / "cross-mode.json"
        path.write_text(
            json.dumps(dict(prerequisites=outcomes, equal_financial_results=matched), indent=2)
            + "\n"
        )
        receipt(folder, mode, "AT-80", candidate, [path], status)


def close_controller(folder, candidate):
    matrix = load_matrix()
    if any(row["id"] == "AT-80" for row in matrix):
        cross_mode_receipts(folder, candidate)
    complete = True
    for mode in MODES:
        child = {
            s["id"]: verify(folder, s["id"], mode, candidate)[0]
            for s in matrix
            if s["id"] not in ("AT-01", "AT-63")
        }
        workloads = {
            scale: verify(folder, "workload-" + scale, mode, candidate)[0] for scale in SCALES
        }
        runtime = folder / mode / "runtime/startup.json"
        missing = missing_evidence_test(folder, mode, candidate)
        if (
            missing["status"] != "PASS"
            or not runtime.is_file()
            or verify(folder, "AT-01", mode, candidate)[0] == "FAILED"
            or not all(v == "PASS" for v in child.values())
            or not all(v == "PASS" for v in workloads.values())
        ):
            complete = False
        proof = folder / mode / "controller.json"
        proof.write_text(
            json.dumps(
                dict(
                    mode=mode,
                    candidate=candidate,
                    children=child,
                    workloads=workloads,
                    missing_evidence=missing,
                ),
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
    timelines = sorted((dest / "checks/G0").glob("*/pool-usage.json"))
    graphs = sorted((dest / "checks/G0").glob("*/dag-graph.json"))
    concurrent = (
        len(timelines) == 1
        and bool(graphs)
        and all(
            pool_usage.concurrency(
                json.loads(timelines[0].read_text()), json.loads(graph.read_text())
            )
            for graph in graphs
        )
    )
    receipt(
        folder,
        mode,
        "AT-86",
        candidate,
        [*proofs, *timelines, *graphs],
        "PASS" if concurrent else "FAILED",
    )
    extended_receipts(folder, mode, candidate, dest, [*proofs, *timelines, *graphs], concurrent)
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


def workload_receipt(run, folder, mode, candidate, scale):
    dest = folder / mode
    manifest = json.loads((run / "startup.json").read_text())
    if (manifest["candidate"], manifest["scale"], manifest["status"], manifest["scope"]) != (
        candidate,
        scale,
        "PASS",
        f"isolated-{mode}-startup",
    ):
        raise ValueError("La carga pertenece a otro candidato, escala o ejecución")
    proof = json.loads((run / "financial.json").read_text())
    if (proof.get("mode"), proof.get("project")) != (mode, manifest["project"]):
        raise ValueError("La prueba financiera pertenece a otra ejecución")
    target = dest / "workloads" / scale
    target.mkdir(parents=True)
    names = ("startup.json", "ready.json", "financial.json")
    for name in names:
        shutil.copyfile(run / name, target / name)
    demos = sorted((run / "checks/G0").glob("*/airflow-demo.json"))
    copies = []
    for demo in demos:
        path = target / f"airflow-demo-{demo.parent.name}.json"
        shutil.copyfile(demo, path)
        copies.append(path)
    status = validate_report(proof, mode, manifest["project"], copies)
    receipt(
        folder,
        mode,
        "workload-" + scale,
        candidate,
        [*(target / n for n in names), *copies],
        status,
    )


def capacity_receipt(run, folder, mode, candidate, scale):
    target = folder / mode / "workloads" / scale
    startup = json.loads((target / "startup.json").read_text())
    proof = run / "sustained-trial.json"
    failure = run / "sustained-trial.failure.json"
    sources = [target / "startup.json"]
    status = "BLOCKED"
    if proof.is_file():
        data = json.loads(proof.read_text())
        valid = (
            data["project"] == startup["project"]
            and data["mode"] == mode
            and data["status"] == "PASS"
            and data["seconds"] == 3600
            and (
                datetime.fromisoformat(data["end"]) - datetime.fromisoformat(data["begin"])
            ).total_seconds()
            == 3600
            and set(data["witnesses"])
            == {"spark_gold", "spark_ml", "sftp_transfer", "sftp_revalidation"}
            and all(data["witnesses"].values())
            and set(data["routes"]) == set(pool_usage.ROUTES)
            and all(route["within_gap_budget"] for route in data["routes"].values())
            and 0 < data["pools"]["control_plane"]["occupancy"] <= 0.70
            and len({row["capture"] for row in data["stimuli"] if row.get("capture")}) == 4
        )
        status = "PASS" if valid else "FAILED"
    elif failure.is_file():
        proof, status = failure, "FAILED"
    if proof.is_file():
        sources.append(target / proof.name)
        shutil.copyfile(proof, sources[-1])
    receipt(folder, mode, "sustained-load", candidate, sources, status)
    recovered = {verify(folder, case, mode, candidate)[0] for case in ("FT-24", "AT-70")}
    if status == "PASS" and recovered != {"PASS"}:
        status = "FAILED" if "FAILED" in recovered else "BLOCKED"
    receipt(folder, mode, "AT-28", candidate, sources, status)


def extended_receipts(folder, mode, candidate, dest, proofs, concurrent):
    scenarios = dict.fromkeys(MESH_SCENARIOS, "NOT_RUN")
    mesh_proofs = list(proofs)
    path = dest / "demo-quality-six.json"
    if path.is_file():
        quality = json.loads(path.read_text())
        dimensions = {
            "accuracy",
            "completeness",
            "consistency",
            "validity",
            "timeliness",
            "uniqueness",
        }
        scenarios = quality.get("scenarios", {})
        valid = (
            quality.get("status") == "PASS"
            and quality.get("mode") == mode
            and quality.get("project") == json.loads(proofs[0].read_text())["project"]
            and set(quality["baseline"]["dimensions"]) == dimensions
            and set(quality["baseline"]["dimensions"].values()) == {"PASS"}
            and dimensions <= scenarios.keys()
            and "multiple_defects" in scenarios
            and all(
                scenarios[name]["adverse"]["dimensions"][name] == "FAIL"
                and set(scenarios[name]["recovery"]["dimensions"].values()) == {"PASS"}
                and all(
                    r.get("test_case_fqn")
                    for phase in ("adverse", "recovery")
                    for r in scenarios[name][phase]["rules"]
                )
                for name in dimensions
            )
            and sum(
                s == "FAIL" for s in scenarios["multiple_defects"]["adverse"]["dimensions"].values()
            )
            >= 2
        )
        receipt(folder, mode, "AT-202", candidate, [*proofs, path], "PASS" if valid else "FAILED")
        scenarios["mesh_terminal_failure"] = "PARTIAL" if valid else "FAILED"
        mesh_proofs.append(path)
    retention = dest / "retention-trial.json"
    if retention.is_file():
        trial = json.loads(retention.read_text())
        valid = (
            trial["project"] == json.loads(proofs[0].read_text())["project"]
            and trial["status"] == "PASS"
            and trial["denied"]["state"] == "failed"
            and trial["preview"]["state"] == trial["applied"]["state"] == "success"
            and trial["receipt"]["deleted"] == 1
            and trial["recovery"]["observation"]
            == {"status": "OBSERVED", "fence": 5, "unclaimed": True}
        )
        receipt(
            folder, mode, "AT-20", candidate, [*proofs, retention], "PASS" if valid else "FAILED"
        )
    elif (failure := dest / "retention-trial.failure.json").is_file():
        receipt(folder, mode, "AT-20", candidate, [*proofs, failure], "FAILED")
    gap = dest / "sftp-gap-trial.json"
    failed_gap = dest / "sftp-gap-trial.failure.json"
    if gap.is_file():
        trial = json.loads(gap.read_text())
        rows = [trial[key] for key in ("initial", "resumed", "extra", "final")]
        valid = (
            trial["project"] == json.loads(proofs[0].read_text())["project"]
            and (trial["mode"], trial["status"]) == (mode, "PASS")
            and len({row["candidate"] for row in rows}) == 1
            and [row["count"] for row in rows[:3]] == [1, 1, 2]
            and all(
                (
                    datetime.fromisoformat(right["last"]) - datetime.fromisoformat(left["last"])
                ).total_seconds()
                >= trial["max_gap_seconds"]
                for left, right in pairwise(rows[:3])
            )
            and rows[-1]["status"] == "RAW_COMMITTED"
        )
        receipt(
            folder,
            mode,
            "sftp-observation-gap",
            candidate,
            [*proofs, gap],
            "PASS" if valid else "FAILED",
        )
    elif failed_gap.is_file():
        receipt(folder, mode, "sftp-observation-gap", candidate, [*proofs, failed_gap], "FAILED")
    mesh = dest / "mesh-demo.json"
    if mesh.is_file():
        demo = json.loads(mesh.read_text())
        runtime = json.loads(proofs[0].read_text())
        project = runtime["project"]
        financial = dest / "financial.json"
        clean = validate_report(
            json.loads(financial.read_text()),
            mode,
            project,
            list((dest / "checks/G0").glob("*/airflow-demo.json")),
        )
        scenarios["mesh_clean_daily"] = (
            clean if demo["project"] == project and demo["status"] == "PASS" else "FAILED"
        )
        mesh_proofs.extend((mesh, financial))
        if demo["project"] == project and demo["status"] == "PASS":
            scenarios["mesh_kafka_window"] = "PARTIAL"
            scenarios["mesh_governance_and_lab"] = "PARTIAL"
            retry = demo["dags"].get("customer_fx_api_ingestion", {}).get("rest_recovery")
            if retry:
                scenarios["mesh_retry_recovery"] = (
                    "PARTIAL" if retry["status"] == "PASS" else "FAILED"
                )

        broker = dest / "broker-readback.json"
        if broker.is_file():
            replay = json.loads(broker.read_text())
            mesh_proofs.append(broker)
            if (
                (replay["project"], replay["mode"], replay["status"]) != (project, mode, "PASS")
                or replay["archive_only"]
                or replay["verified"] <= 0
            ):
                scenarios["mesh_kafka_window"] = "FAILED"
        native = dest / "native-backfill.json"
        late = dest / "sftp-late-trial.json"
        if late.is_file():
            trial = json.loads(late.read_text())
            scenarios["mesh_sftp_late_file"] = (
                "PARTIAL" if trial["project"] == project and trial["status"] == "PASS" else "FAILED"
            )
            mesh_proofs.append(late)
        parallel = dest / "parallel-trial.json"
        if parallel.is_file():
            trial = json.loads(parallel.read_text())
            valid = (
                trial["project"] == project
                and trial["status"] == "PASS"
                and len(set(trial["sftp"]["maps"])) >= 2
                and bool(trial["masters"]["overlap"])
            )
            if not valid:
                scenarios["mesh_parallel_sources"] = "FAILED"
            elif concurrent:
                scenarios["mesh_parallel_sources"] = "PASS"
            else:
                scenarios["mesh_parallel_sources"] = "PARTIAL"
            mesh_proofs.append(parallel)
        if native.is_file():
            mesh_proofs.append(native)
            replay = json.loads(native.read_text())
            ordinary = replay.get("stimuli", [])
            masters = demo["dags"]["master_data_ingestion"]
            live = (
                replay["project"] == demo["project"] == project
                and replay["status"] == demo["status"] == "PASS"
                and [item["version"] for item in ordinary] == [1, 2, 3]
                and len({item["window"]["start"] for item in ordinary}) == 3
                and replay.get("next_run_after")
                and masters.get("next_run_after")
                and replay["unchanged_cursor"]
                and replay["unchanged_asset_events"]
                and all(
                    row["run_type"] == "scheduled"
                    and row["state"] == "success"
                    and row["data_interval_start"]
                    and row["data_interval_end"]
                    and all(row[key] for key in ("queued_at", "start_date", "end_date"))
                    and datetime.fromisoformat(row["queued_at"])
                    <= datetime.fromisoformat(row["start_date"])
                    < datetime.fromisoformat(row["end_date"])
                    for row in (masters, *(item["run"] for item in ordinary))
                )
            )
            scenarios["mesh_scheduled_incremental"] = "PASS" if live else "FAILED"
            receipt(
                folder,
                mode,
                "AT-67",
                candidate,
                [*proofs, mesh, native],
                "PASS" if live else "FAILED",
            )
            history = dest / "historical-trial.json"
            historical_proofs, status = [*proofs, native], "BLOCKED"
            if history.is_file():
                mesh_proofs.append(history)
                historical_proofs.append(history)
                p18 = json.loads(history.read_text())
                valid = (
                    replay["project"] == p18["project"] == project
                    and replay["status"] == p18["status"] == "PASS"
                    and len(replay["results"]) == len(replay["success"]["runs"]) == 2
                    and [run["state"] for run in replay["rejection"]["runs"]] == ["failed"]
                    and replay["unchanged_cursor"]
                    and replay["unchanged_asset_events"]
                    and replay["unchanged_publications"]
                    and p18["approved"]["run_type"] == p18["preview"]["run_type"] == "manual"
                    and p18["approved"]["state"] == p18["preview"]["state"] == "success"
                    and p18["denial"]["state"] == "failed"
                    and p18["before"] != p18["after"]
                )
                status = "PASS" if valid else "FAILED"
            scenarios["mesh_manual_backfill"] = status
            receipt(folder, mode, "AT-77", candidate, historical_proofs, status)
    for module, scenario in (
        ("broker-readback", "mesh_kafka_window"),
        ("native-backfill", "mesh_scheduled_incremental"),
        ("historical-trial", "mesh_manual_backfill"),
        ("sftp-late-trial", "mesh_sftp_late_file"),
        ("parallel-trial", "mesh_parallel_sources"),
    ):
        failure = dest / (module + ".failure.json")
        if failure.is_file():
            mesh_proofs.append(failure)
            scenarios[scenario] = "FAILED"
    states = set(scenarios.values())
    status = "PASS" if states == {"PASS"} else "FAILED" if "FAILED" in states else "BLOCKED"
    coverage = dest / "mesh-scenario-coverage.json"
    coverage.write_text(json.dumps(dict(status=status, scenarios=scenarios), indent=2) + "\n")
    receipt(folder, mode, "AT-78", candidate, [*mesh_proofs, coverage], status)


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


@trial_signals()
def main():
    start = monotonic()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", action="store_true")
    parser.add_argument("--scale", choices=SCALES, default="tiny")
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
        blocked = "Imágenes del candidato sin reconstruir"
        with (folder / "images.log").open("wb") as log:
            subprocess.run(
                ["make", "bootstrap"],
                cwd=ROOT,
                stdout=log,
                stderr=subprocess.STDOUT,
                timeout=3600,
                check=True,
            )
        if checksum(CANDIDATE) != candidate:
            raise ValueError("El candidato cambió durante la reconstrucción de las imágenes")
        blocked = None
        # Verificar el supervisor de host antes de ocupar los puertos con Compose.
        for mode in reversed(MODES):
            for scale in (opts.scale, *(value for value in SCALES if value != opts.scale)):
                principal = scale == opts.scale
                try:
                    run = trial(
                        mode,
                        ingestion=True,
                        financial=True,
                        scale=scale,
                        quality=principal,
                        mesh=principal,
                        capacity=not principal,
                        extended=principal,
                        coordinated_backup=principal and mode == "compose",
                    )
                    workload_receipt(run, folder, mode, candidate, scale)
                    if principal:
                        runtime_receipts(run, folder, mode, candidate)
                    else:
                        capacity_receipt(run, folder, mode, candidate, scale)
                except TrialFailed as exc:
                    target = folder / mode / "failures" / scale
                    shutil.copytree(exc.evidence, target)
                    failure = target / "startup.json"
                    receipt(folder, mode, "workload-" + scale, candidate, [failure], "FAILED")
                    if principal:
                        receipt(folder, mode, "AT-01", candidate, [failure], "FAILED")
                    print("Falló la validación de", mode, scale, str(exc), flush=True)
                except (
                    OSError,
                    ValueError,
                    RuntimeError,
                    KeyError,
                    TypeError,
                    subprocess.SubprocessError,
                ) as exc:
                    print("Falló la validación de", mode, scale, type(exc).__name__, flush=True)
                    if principal:
                        receipt(folder, mode, "AT-01", candidate, [], "FAILED")
                if checksum(CANDIDATE) != candidate:
                    blocked = "El candidato fue reemplazado durante la validación"
                    break
            if checksum(CANDIDATE) != candidate:
                blocked = "El candidato fue reemplazado durante la validación"
                break
        if not blocked:
            close_controller(folder, candidate)
        passed = evaluate(folder, candidate, blocked)
    except TrialInterrupted as interruption:
        try:
            temporary = folder / "interruption.tmp"
            temporary.write_text(
                json.dumps(dict(status="INTERRUPTED", candidate=candidate, code=interruption.code))
                + "\n"
            )
            temporary.replace(folder / "interruption.json")
            if not (folder / "results").exists():
                evaluate(folder, candidate, blocked, interrupted=True)
        except (OSError, TypeError, ValueError) as exc:
            print("No se pudo conservar la matriz parcial", type(exc).__name__, flush=True)
        raise
    except BaseException:
        evaluate(folder, candidate, blocked)
        raise
    if not passed:
        raise SystemExit("G6 incompleta. Consultar acceptance.json y acceptance.xml")
    if opts.release:
        publish(folder, CANDIDATE, candidate, monotonic() - start)


if __name__ == "__main__":
    main()
