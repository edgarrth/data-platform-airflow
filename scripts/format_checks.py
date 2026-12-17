"""Conciliación de las versiones previas y posteriores a interrumpir cada driver."""

import json
import os
import re
import subprocess
import sys
import time
from contextlib import redirect_stdout
from uuid import UUID, uuid5

from scripts.evidence import ROOT


def evaluate(report):
    run = UUID(report["experiment"])
    before = after = None
    statuses = {}
    for code, case in (("P21", "FT-16"), ("P22", "FT-17")):
        row = report["results"][code]
        result = row["result"]
        plan = row["plan"]
        identity = uuid5(run, code).hex
        expected = (
            "lake.lab.payments_" + identity
            if code == "P21"
            else f"s3://format-lab/runs/{run.hex}/{identity}/delta"
        )
        valid = bool(
            row["exit_code"] == 42
            and result["reconciled"] is True
            and result["table"] == expected
            and result["records"] >= 3
            and result["original"] == row["initial"]["version"]
            and result["current"] != result["original"]
            and result["current"] == row["committed"]["version"]
            and result["after"] == row["committed"]["checksum"] == plan["after"]
            and result["before"] == plan["before"]
            and result["before"] != result["after"]
            and all(re.fullmatch("[a-f0-9]{64}", result[k]) for k in ("before", "after"))
        )
        if code == "P21":
            before, after = result["before"], result["after"]
        else:
            valid = (
                valid
                and (before, after) == (result["before"], result["after"])
                and plan["input"] == report["results"]["P21"]["plan"]["input"]
            )
            statuses["AT-24"] = bool(
                valid
                and result["original"] == 1
                and result["current"] == 4
                and result["parquet"]
                and all(
                    r["bytes"] > 0 and r["key"].startswith(f"runs/{run.hex}/{identity}/parquet/")
                    for r in result["parquet"]
                )
            )
        statuses[case] = valid
    check = report.get("conflict", {})
    before = check.get("before", {})
    table = report["results"]["P21"]["result"]
    statuses["FT-18"] = bool(
        statuses["FT-16"]
        and check.get("status") == 409
        and check.get("started")
        and check["started"] != check.get("restarted")
        and check.get("restarted")
        and before == check.get("restored") == check.get("after")
        and before.get("snapshot") == table["current"]
        and "lake.lab." + before.get("table", "") == table["table"]
        and before.get("location")
        and before.get("uuid")
        and re.fullmatch("[0-9a-f]{64}", before.get("digest", ""))
        and check.get("stale") == table["original"]
    )
    reader = check.get("pyiceberg", {})
    statuses["AT-23"] = (
        statuses["FT-18"] and reader.get("files", 0) > 0 and reader.get("snapshots", 0) >= 2
    )
    return statuses


def conflict(mode, project, experiment):
    from scripts.financial_trial import probe
    from scripts.host_network import COMPOSE, HOST

    if (
        not re.fullmatch("edep-test-[a-f0-9]{16}", project)
        or os.environ.get("COMPOSE_PROJECT_NAME") != project
    ):
        raise ValueError("No se permite reiniciar Polaris fuera del ensayo")
    dc = HOST if mode == "host" else COMPOSE
    target = subprocess.check_output(
        [*dc, "-p", project, "ps", "-q", "polaris"], text=True, timeout=25
    ).strip()
    if not re.fullmatch("[0-9a-f]{12,64}", target):
        raise ValueError("Se requiere un único Polaris")

    def state():
        (info,) = json.loads(subprocess.check_output(["docker", "inspect", target], timeout=15))
        labels = info["Config"]["Labels"]
        if (
            labels.get("com.docker.compose.project") != project
            or labels.get("com.docker.compose.service") != "polaris"
        ):
            raise ValueError("Servicio ajeno al proyecto temporal")
        return info["State"]

    script = (ROOT / "tests/integration/lakehouse/conflict.py").read_text()

    def inspect_table(stale):
        return probe(
            mode, project, script + f"\nprint(json.dumps(check('{UUID(experiment)}',{stale})))\n"
        )

    before = inspect_table(False)
    started = state()["StartedAt"]
    subprocess.check_output(["docker", "restart", "--timeout", "30", target], timeout=90)
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        now = state()
        if now["StartedAt"] != started and now["Health"]["Status"] == "healthy":
            return dict(
                before=before, started=started, restarted=now["StartedAt"], **inspect_table(True)
            )
        time.sleep(3)
    raise TimeoutError("Polaris no recuperado")


ENGINES = ("duckdb_analytics_validation", "lakehouse_format_benchmark")


def reader_source(experiment, script):
    source = f"experiment={str(UUID(experiment))!r}" + chr(10) + script
    compile(source, "<g6-reader>", "exec")
    return source


def benchmark(mode, project, experiment):
    import httpx

    from scripts.demo import Airflow, exercise
    from scripts.financial_trial import probe

    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20) as client:
        runs = exercise(
            Airflow(client), list(ENGINES), 1150, conf={"experiment": str(UUID(experiment))}
        )
    script = """
import json
from pe.axiz.pipelines.jobs.spark.runtime import control
from pe.axiz.pipelines.jobs.python.processing.plans import digest
results={}
with control() as db:
    for process,ref,result,sha in db.execute(
        "SELECT process,input_ref,result,sha256 FROM control.lab_experiment WHERE experiment=%s AND process IN ('P23','P25')",
        (experiment,)):
        if digest([ref,result])!=sha:
            raise ValueError("Informe de lectura alterado")
        for fmt in ("iceberg","parquet","delta"):
            del result[fmt]["plan"]
        results[process]=dict(ref=ref,result=result)
print(json.dumps(results))
"""
    return dict(
        runs=runs,
        results=probe(mode, project, reader_source(experiment, script)),
    )


def equivalent(report):
    bench = report.get("benchmark", {})
    if set(bench.get("runs", {})) != set(ENGINES) or any(
        row["state"] != "success" or row["run_type"] != "manual" for row in bench["runs"].values()
    ):
        return False
    a, b = (report["results"][code]["result"] for code in ("P21", "P22"))
    if not a.get("totals") or a["totals"] != b["totals"] or a["records"] != b["records"]:
        return False
    for code, n in (("P23", 1), ("P25", 3)):
        entry = bench["results"][code]
        r = entry["result"]
        if (
            entry["ref"] != dict(snapshot=a["current"], version=b["current"])
            or r["sha256"] != a["after"]
            or r["rss_kib"] <= 0
            or r["parquet_bytes"] <= 0
            or r["spark_s"] != [a["spark_read_s"], b["spark_read_s"]]
            or min(r["spark_s"]) <= 0
        ):
            return False
        for fmt in ("iceberg", "parquet", "delta"):
            data = r[fmt]
            if (
                data["rows"] != a["records"]
                or data["checksum"] != a["after"]
                or data["totals"] != a["totals"]
                or len(data["duckdb_seconds"]) != n
                or min(data["duckdb_seconds"]) <= 0
            ):
                return False
    return True


def compact(mode, project, experiment):
    import httpx

    from scripts.demo import Airflow, exercise
    from scripts.financial_trial import probe

    name = "lakehouse_table_maintenance"
    light = {}

    def observe_contention(api, pending):
        if light or name not in pending:
            return
        run_id = pending[name]
        path = f"/{name}/dagRuns/{run_id}/taskInstances"
        try:
            rows = api.request("GET", path, params={"limit": 50})["task_instances"]
            tasks = {
                row["task_id"]: row["state"]
                for row in rows
                if row["task_id"] in {"compact.iceberg", "compact.delta_parquet"}
            }
            if set(tasks.values()) not in ({"running", "scheduled"}, {"running", "queued"}):
                return
            light.update(exercise(api, ["customer_fx_api_ingestion"], 180))
        except (OSError, ValueError, RuntimeError, httpx.HTTPError) as error:
            light["error"] = type(error).__name__

    with httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20) as client:
        runs = exercise(
            Airflow(client),
            [name],
            1800,
            conf={"experiment": str(UUID(experiment)), "operation": "compact"},
            on_pending=observe_contention,
        )
    script = """
import json
from uuid import UUID
from pe.axiz.pipelines.jobs.spark.runtime import control
from pe.axiz.pipelines.jobs.spark.maintenance import verify
from pe.axiz.pipelines.jobs.python.processing.plans import digest
with control() as db:
    hashes=verify(db,UUID(experiment))
    ref,dry,sha=db.execute("SELECT input_ref,result,sha256 FROM control.lab_experiment WHERE experiment=%s AND process='P24'",(experiment,)).fetchone()
    if digest([ref,dry])!=sha:
        raise ValueError("Inventario P24 alterado")
    reports=dict(db.execute("SELECT process,results FROM control.operation_report WHERE run_id=%s AND process IN ('P24_ICEBERG','P24_DELTA')",(experiment,)).fetchall())
    print(json.dumps(dict(dry=dry,hashes=hashes,reports=reports)))
"""
    return dict(
        run=runs[name],
        light_during_compaction=light,
        **probe(mode, project, reader_source(experiment, script)),
    )


def protected(report):
    maintenance = report["maintenance"]
    dry = maintenance["dry"]
    run = maintenance["run"]
    if (
        run["state"] != "success"
        or run["run_type"] != "manual"
        or dry["dry_run"] is not True
        or dry["removed"] != 0
    ):
        return False
    refs = []
    for engine, code in (("P24_ICEBERG", "P21"), ("P24_DELTA", "P22")):
        entry = maintenance["reports"][engine]
        data = entry["report"]
        source = report["results"][code]["result"]
        versions = [source["original"], source["current"]]
        refs.extend(versions)
        field = "snapshot" if code == "P21" else "version"
        if (
            entry["hash"] != maintenance["hashes"][engine]
            or data["reader_verified"] is not True
            or data["sha256"] != source["after"]
            or data["protected"] != versions
            or not 0 < data["after"]["files"] < data["before"]["files"]
            or data["after"][field] == data["before"][field]
        ):
            return False
    delta = maintenance["reports"]["P24_DELTA"]["report"]
    return (
        dry["protected"] == refs
        and maintenance["reports"]["P24_ICEBERG"]["report"]["expired"] == 0
        and delta["removed"] == delta["vacuum_dry_run"] == 0
        and delta["retention"] == "interval 7 days"
        and dry["parquet_files"] == delta["parquet"]["before"] > 0
        and len(delta["parquet"]["after"]) == 1
    )


def run(mode, project):
    from scripts.financial_trial import probe

    driver = ROOT / "tests/integration/lakehouse/interruption.py"
    report = probe(mode, project, driver.read_text(), timeout=4000)
    try:
        report["conflict"] = conflict(mode, project, report["experiment"])
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        report["conflict"] = dict(error=type(exc).__name__)
    try:
        with redirect_stdout(sys.stderr):
            report["benchmark"] = benchmark(mode, project, report["experiment"])
    except Exception as exc:
        report["benchmark"] = dict(error=type(exc).__name__)
    try:
        with redirect_stdout(sys.stderr):
            report["maintenance"] = compact(mode, project, report["experiment"])
    except Exception as exc:
        report["maintenance"] = dict(error=type(exc).__name__)
    print(json.dumps(report))
