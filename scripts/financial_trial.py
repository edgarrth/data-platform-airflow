"""Ejecutar el recorrido financiero únicamente en el laboratorio efímero de G6."""

import argparse
import json
import os
import re
import subprocess
from decimal import Decimal
from uuid import UUID

from scripts import semantic_failure, settlement_checks
from scripts.evidence import ROOT
from scripts.financial_checks import DIRECT, GRAINS, compare
from scripts.host_network import inspect_services
from scripts.host_runtime import command
from scripts.status import COMPOSE

STAGES = (
    ("kafka_event_dispatch", "cdc_ingestion_reconciliation"),
    ("reference_data_processing",),
    ("authorizations_silver",),
    ("payments_silver",),
    ("settlements_silver", "disputes_silver"),
    ("financial_reconciliation",),
    ("financial_gold_build",),
    ("metadata_inventory",),
    ("metadata_lineage_sync", "metadata_quality_sync"),
    ("metadata_governance_sync",),
    ("gold_iceberg_publication",),
    ("settlement_export", "semantic_model_build"),
    ("semantic_publication",),
)
CASES = ("AT-36", "AT-37", "AT-44")


def probe(mode, project, script):
    if (
        not re.fullmatch(r"edep-test-[0-9a-f]{16}", project)
        or os.environ.get("COMPOSE_PROJECT_NAME") != project
    ):
        raise ValueError("Se requiere un proyecto de ensayo")
    if mode == "host":
        args, env = command(inspect_services(), "airflow-worker", ["python", "-B", "-"])
    elif mode == "compose":
        args, env = (
            [*COMPOSE, "-p", project, "exec", "-T", "airflow-worker", "python", "-B", "-"],
            None,
        )
    else:
        raise ValueError("Modalidad incorrecta")
    return json.loads(subprocess.check_output(args, env=env, input=script, text=True, timeout=300))


def run(mode, project, platform, invoke, evidence, dc):
    stage = "ingestion"
    result = dict(project=project, mode=mode, status="FAILED", completed=[])
    try:
        for dags in STAGES:
            stage = "+".join(dags)
            print(project, stage, flush=True)
            events = dags == STAGES[0]
            opts = ["--wait-for-windows"] if events else []
            timeout = 2700 if events else 1800
            invoke(
                [platform, "-u", "-m", "scripts.demo", "--timeout", str(timeout), *opts, *dags],
                timeout + 300,
            )
            result["completed"].extend(dags)
        stage = "financial_checks"
        checks = json.loads(
            invoke(
                [platform, "-m", "scripts.financial_trial", "--mode", mode, "--project", project],
                360,
            )
        )
        result.update(checks=checks, status="PASS")
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        result.update(stage=stage, error=type(exc).__name__)
        # Guardar sólo el tipo de excepción y el paso, nunca los parámetros del worker.
        print(project, stage, type(exc).__name__, flush=True)
        if isinstance(exc, subprocess.CalledProcessError) and exc.stderr:
            for line in exc.stderr.splitlines()[-6:]:
                if re.fullmatch(
                    r"(?:RuntimeError: Falló [a-z_]+ en [\w.:+-]+|(?:ValueError|TimeoutError): [\w ,.-]+)",
                    line,
                ):
                    print(line[:160], flush=True)
    (evidence / "financial.json").write_text(json.dumps(result, indent=2) + "\n")

    if result["status"] == "PASS":
        checks = result["checks"]
        audit(
            evidence / "semantic-access.json",
            semantic_failure.check,
            project,
            dc,
            invoke,
            platform,
            mode,
            checks,
        )
        audit(evidence / "settlements.json", settlement_checks.audit, dc, invoke, checks["gold"])


def audit(path, check, *args):
    try:
        details = check(*args)
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        details = {"error": type(exc).__name__}
    path.write_text(json.dumps(details, indent=2) + "\n")


def validate_report(summary, mode, project, demos):
    if summary.get("mode") != mode or summary.get("project") != project:
        raise ValueError("Informe de otro laboratorio")
    if summary.get("status") != "PASS":
        return "FAILED" if summary.get("stage") == "financial_checks" else "BLOCKED"
    stages = [name for stage in STAGES for name in stage]
    confirmed = set()
    for path in demos:
        report = json.loads(path.read_text())
        if report["status"] == "PASS":
            for name, run_info in report["dags"].items():
                if run_info["state"] == "success" and run_info["dag_run_id"]:
                    confirmed.add(name)
    if summary["completed"] != stages or set(stages) - confirmed:
        raise ValueError("Faltan ejecuciones de Airflow")
    data = summary["checks"]
    if UUID(data["semantic"]) == UUID(data["gold"]) or set(data["views"]) != set(GRAINS):
        raise ValueError("Vistas o identificadores inválidos")
    if (
        set(data["governance"]) != {"G01", "G02", "G03", "G04"}
        or min(data["governance"].values()) < 1
    ):
        raise ValueError("Gobierno sin verificar")
    for name, ref in data["views"].items():
        if (
            ref["grain"] != GRAINS[name]
            or ref["rows"] < 1
            or not all(ref[k] for k in ("table", "contract", "source", "columns"))
        ):
            raise ValueError("Referencia incompleta")
    queries = data["queries"]
    if queries["zero_denominator"] != "NULL" or set(queries["negative"]) != {
        "STALE_RELEASE",
        "AMBIGUOUS_CURRENCY",
        "AMBIGUOUS_TERM",
        "UNSUPPORTED_DIMENSION",
        "INVALID_PARAMETER",
        "QUERY_BUDGET_EXCEEDED",
    }:
        raise ValueError("Faltan consultas de control")
    intervals = {}
    for row in queries["positive"]:
        dates = row["start"], row["end"]
        intervals.setdefault(dates, set()).add(row["metric"])
        expected = {k: Decimal(v) for k, v in row["expected"].items()}
        if (
            set(expected) != {"PEN", "USD"}
            or dates[0] >= dates[1]
            or not all(x.is_finite() for x in expected.values())
        ):
            raise ValueError("Cobertura incorrecta")
        for source in ("direct", "observed"):
            compare(list(row[source].items()), expected)
    if (
        len(queries["positive"]) != 16
        or len(intervals) != 2
        or any(metrics != set(DIRECT) for metrics in intervals.values())
    ):
        raise ValueError("Faltan indicadores o períodos")
    return "PASS"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("compose", "host"), required=True)
    parser.add_argument("--project", required=True)
    opts = parser.parse_args()
    print(
        json.dumps(
            probe(opts.mode, opts.project, (ROOT / "scripts/financial_checks.py").read_text())
        )
    )


if __name__ == "__main__":
    main()
