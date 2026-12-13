"""Consulta las vistas públicas con intenciones acotadas y contexto de versión."""

import argparse
import json
import subprocess
import sys
from datetime import date
from pathlib import Path


def query(argv):
    from pe.axiz.pipelines.jobs.python.semantic import engine
    from pe.axiz.pipelines.jobs.python.semantic.release import connection

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action", choices=["metrics", "dimensions", "describe", "explain", "query", "verify"]
    )
    parser.add_argument("--metric")
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--release")
    parser.add_argument("--currency", choices=["PEN", "USD"])
    parser.add_argument("--dimension", action="append")
    parser.add_argument("--limit", type=int, default=1000)
    args = parser.parse_args(argv)
    if args.action == "metrics":
        return engine.list_metrics()
    if args.action == "dimensions":
        return engine.list_dimensions(args.metric)
    with connection(reader=True) as db:
        context = engine.describe_model(db)
        if args.action == "describe":
            return context
        if args.action == "verify":
            return verify(db, engine, context["semantic_release_id"])
        if not (args.start and args.end and args.metric and args.release):
            parser.error("Se requieren --start, --end, --metric y --release")
        intent = engine.Intent(
            args.metric,
            args.start,
            args.end,
            args.release,
            tuple(args.dimension or engine.GRAINS.get(args.metric, ("currency",))),
            args.currency,
            args.limit,
        )
        if args.action == "explain":
            if context["semantic_release_id"] != args.release:
                raise ValueError("STALE_RELEASE")
            return engine.explain(intent, "semantic_reader")
        return engine.execute(db, intent, "semantic_reader")


def verify(db, engine, key):
    from pe.axiz.pipelines.jobs.python.semantic.regression import exercise

    counts = exercise(key, active=True)
    start, end = db.execute(
        "SELECT min(business_date),max(business_date)+1 FROM semantic.daily_payment_metrics"
    ).fetchone()
    checks = {}
    for name, dims in engine.GRAINS.items():

        def run(metric=name, dimensions=dims, currency=None):
            return engine.execute(
                db, engine.Intent(metric, start, end, key, dimensions, currency), "semantic_reader"
            )["rows"]

        all_rows = run()
        for cur in ("PEN", "USD"):
            rows = run(currency=cur)
            if not rows or sorted(rows) != sorted(row for row in all_rows if row[0] == cur):
                raise ValueError(f"Error de partición en {name} {cur}")
            checks[f"{name}/{cur}"] = len(rows)
    return dict(release=key, metrics=counts, partitions=checks)


def main():
    if __file__ == "<stdin>":
        print(json.dumps(query(sys.argv[1:]), ensure_ascii=False, default=str, allow_nan=False))
        return
    root = Path(__file__).resolve().parents[1]
    cmd = [
        "docker",
        "compose",
        "--env-file",
        ".env",
        "-f",
        "infrastructure/compose.yaml",
        "exec",
        "-T",
        "airflow-worker",
        "python",
        "-B",
        "-",
        *sys.argv[1:],
    ]
    result = subprocess.run(
        cmd,
        input=Path(__file__).read_bytes(),
        cwd=root,
        stdout=subprocess.PIPE,
        timeout=180,
        check=True,
    )
    body = json.loads(result.stdout)
    if sys.argv[1:] == ["verify"]:
        from scripts.evidence import record

        print(record("semantic-queries", dict(status="PASS", **body)).relative_to(root))
    print(json.dumps(body, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
