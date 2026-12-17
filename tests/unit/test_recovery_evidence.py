"""El controlador de G6 debe detectar evidencia incompleta o mezclada."""

from uuid import uuid4, uuid5

from scripts import format_checks, insights_checks


def test_require_same_input_and_hash():
    run = uuid4()
    results = {}
    for process in ("P21", "P22"):
        identity = uuid5(run, process).hex
        prefix = f"runs/{run.hex}/{identity}"
        plan = dict(before="a" * 64, after="b" * 64, input=dict(snapshot=4))
        table = (
            "lake.lab.payments_" + identity
            if process == "P21"
            else "s3://format-lab/" + prefix + "/delta"
        )
        results[process] = dict(
            exit_code=42,
            initial=dict(version=1),
            committed=dict(version=4, checksum=plan["after"]),
            plan=plan,
            result=dict(
                original=1,
                current=4,
                before=plan["before"],
                after=plan["after"],
                records=100,
                table=table,
                reconciled=True,
                parquet=[dict(key=prefix + "/parquet/file.parquet", bytes=100)],
            ),
        )
    report = dict(experiment=str(run), results=results)
    assert not format_checks.evaluate(report)["FT-18"]
    metadata = dict(
        snapshot=4,
        table=results["P21"]["result"]["table"][9:],
        location="s3://lab/x",
        uuid=str(run),
        digest="c" * 64,
    )
    report["conflict"] = dict(
        pyiceberg=dict(files=2, snapshots=3),
        status=409,
        started="first",
        restarted="second",
        before=metadata,
        restored=metadata,
        after=metadata,
        stale=1,
    )
    assert all(format_checks.evaluate(report).values())
    report["conflict"]["after"] = {**metadata, "snapshot": 5}
    assert not format_checks.evaluate(report)["FT-18"]
    results["P22"]["plan"]["input"]["snapshot"] = 5
    assert format_checks.evaluate(report) == {
        "AT-23": False,
        "AT-24": False,
        "FT-16": True,
        "FT-17": False,
        "FT-18": False,
    }
    results["P21"]["result"]["after"] = "c" * 64
    assert not any(format_checks.evaluate(report).values())


def test_native_coverage_is_not_a_substitute_for_inventory():
    goals = {key: dict(id=key, result=[dict(value="100")]) for key in ("owner", "description")}
    names = sorted(f"t{i}" for i in range(25))
    report = dict(
        enabled=True,
        activity=True,
        filters=["all"],
        expected=names,
        latest=goals,
        native=dict(stats=dict(failedRecords=0, successRecords=100, totalRecords=100), goals=goals),
        assets=[
            dict(id=name, fqn=name, owners=["payments_data"], described=True, snapshot=1)
            for name in names
        ],
    )
    assert insights_checks.covered(report)
    report["assets"][4]["owners"] = []
    assert not insights_checks.covered(report)
    report["assets"].pop(4)
    assert not insights_checks.covered(report)


def test_benchmark_requires_three_formats_and_common_version():
    inputs = dict(records=9, totals={"PEN": "17.23"}, after="a" * 64, spark_read_s=0.2)
    report = {
        "results": {
            code: {"result": dict(inputs, current=v)} for code, v in (("P21", 15), ("P22", 4))
        }
    }
    bench = report["benchmark"] = dict(
        runs={k: dict(state="success", run_type="manual") for k in format_checks.ENGINES},
        results={},
    )
    for code, n in (("P23", 1), ("P25", 3)):
        result = dict(sha256=inputs["after"], rss_kib=100, spark_s=[0.2, 0.2], parquet_bytes=100)
        for fmt in ("iceberg", "delta", "parquet"):
            result[fmt] = dict(
                rows=9, totals={"PEN": "17.23"}, checksum=inputs["after"], duckdb_seconds=[0.5] * n
            )
        bench["results"][code] = dict(ref=dict(snapshot=15, version=4), result=result)
    assert format_checks.equivalent(report)
    bench["results"]["P25"]["result"]["delta"]["totals"]["PEN"] = "17.24"
    assert not format_checks.equivalent(report)
    assert not format_checks.equivalent({})


def test_metric_fixtures_must_run_without_omissions(tmp_path):
    from scripts.validate_all import fixture_checks

    path = tmp_path / "ml.xml"
    assert not fixture_checks(path)
    names = [
        "test_metrics_and_invalid_scores",
        "test_embargo_and_coverage",
        "test_independent_oracle_and_calibration_edges",
        *(f"test_insufficient[{i}]" for i in range(4)),
    ]
    xml = (
        "<testsuite>"
        + "".join(f'<testcase name="{name}"></testcase>' for name in names)
        + "</testsuite>"
    )
    path.write_text(xml)
    assert fixture_checks(path)
    for failure in ("skipped", "error", "failure"):
        path.write_text(xml.replace("</testcase>", f"<{failure}/></testcase>", 1))
        assert not fixture_checks(path)


def test_compaction_requires_preserved_readers_and_zero_deletions():
    from copy import deepcopy

    dry = dict(dry_run=True, removed=0, protected=[12, 18, 1, 4], parquet_files=3)
    maintenance = dict(dry=dry, run=dict(state="success", run_type="manual"), reports={}, hashes={})
    report = dict(maintenance=maintenance, results={})
    for code, engine, field, start, end in (
        ("P21", "P24_ICEBERG", "snapshot", 12, 18),
        ("P22", "P24_DELTA", "version", 1, 4),
    ):
        report["results"][code] = dict(result=dict(original=start, current=end, after="a" * 64))
        row = dict(
            reader_verified=True,
            before={"files": 4, field: 7},
            after={"files": 1, field: 8},
            protected=[start, end],
            sha256="a" * 64,
        )
        if code == "P21":
            row.update(expired=0)
        else:
            row.update(
                removed=0,
                vacuum_dry_run=0,
                retention="interval 7 days",
                parquet=dict(before=3, after=[{}]),
            )
        maintenance["reports"][engine] = dict(hash="e" * 64, report=row)
        maintenance["hashes"][engine] = "e" * 64
    assert format_checks.protected(report)
    for change in ({"reader_verified": False}, {"expired": 1}, {"protected": [18]}):
        altered = deepcopy(report)
        altered["maintenance"]["reports"]["P24_ICEBERG"]["report"].update(change)
        assert not format_checks.protected(altered)


def test_format_result_is_one_json_document(monkeypatch, capsys):
    import json

    from scripts import financial_trial

    experiment = str(uuid4())

    def progress(*args, **kwargs):
        print("DAG manual confirmado", flush=True)
        return {"ok": True}

    monkeypatch.setattr(financial_trial, "probe", lambda *a, **kw: dict(experiment=experiment))
    monkeypatch.setattr(format_checks, "conflict", lambda *a: {})
    monkeypatch.setattr(format_checks, "benchmark", progress)
    monkeypatch.setattr(format_checks, "compact", progress)
    format_checks.run("host", "edep-test-0123456789abcdef")
    captured = capsys.readouterr()
    result = json.loads(captured.out)
    assert result["experiment"] == experiment
    assert result["benchmark"]["ok"] and result["maintenance"]["ok"]
    assert captured.err.count("confirmado") == 2


def test_reader_sources_compile_with_the_actual_experiment():
    import ast
    import inspect

    import pytest

    experiment = str(uuid4())
    for owner in (format_checks.benchmark, format_checks.compact):
        body = ast.parse(inspect.getsource(owner))
        (script,) = [
            node.value.value
            for node in ast.walk(body)
            if isinstance(node, ast.Assign)
            and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id == "script"
        ]
        result = ast.parse(format_checks.reader_source(experiment, script))
        assert result.body[0].value.value == experiment
        assert result.body[1].names[0].name == "json"
    with pytest.raises(ValueError):
        format_checks.reader_source("not-a-uuid", "pass")
