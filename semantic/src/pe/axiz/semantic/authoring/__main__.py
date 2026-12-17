"""Intercambio de contratos de pagos. Las fórmulas ejecutables requieren revisión de código."""

import argparse
import json
import subprocess
import sys
from pathlib import Path

from jsonschema import Draft202012Validator
from pe.axiz.pipelines.jobs.python.processing.plans import digest
from pe.axiz.pipelines.jobs.python.semantic import engine
from pe.axiz.pipelines.jobs.python.semantic.model import MODEL_VERSION, RISK_VIEWS, VIEWS

VIEWS_FOR_AUTHORING = {**VIEWS, **RISK_VIEWS}


def export():
    return dict(
        model="payments",
        version=MODEL_VERSION,
        views=VIEWS_FOR_AUTHORING,
        metrics={
            k: dict(
                **v,
                dimensions=list(engine.list_dimensions(k)),
                expression_sha256=digest(engine.ALL_METRICS[k][1]).hex(),
            )
            for k, v in engine.list_metrics().items()
        },
    )


def plan(doc):
    expected = export()
    schema = {
        "type": "object",
        "additionalProperties": False,
        "required": list(expected),
        "properties": {
            "model": {"const": "payments"},
            "version": {"type": "string", "pattern": r"^[0-9]+\.[0-9]+\.[0-9]+$"},
            "views": {"type": "object", "minProperties": 1},
            "metrics": {"type": "object", "minProperties": 1},
        },
    }
    Draft202012Validator(schema).validate(doc)
    changes = []
    for kind in ("views", "metrics"):
        for field in sorted(set(expected[kind]) | set(doc[kind])):
            if expected[kind].get(field) != doc[kind].get(field) or field not in expected[kind]:
                changes.append(kind + "." + field)
    if expected["version"] != doc["version"]:
        changes.append("version")
    return dict(
        sha256=digest(doc).hex(),
        approved_sha256=digest(expected).hex(),
        changes=changes,
        compatible=doc == expected,
        dependencies={k: v[0] for k, v in VIEWS_FOR_AUTHORING.items()},
    )


def unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Campo repetido en contrato")
    return result


def load(path):
    if path.stat().st_size > 262144:
        raise ValueError("Contrato demasiado grande")
    return json.loads(path.read_text(), object_pairs_hook=unique)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "action",
        choices=("export", "import", "validate", "describe", "plan", "test", "publish", "rollback"),
    )
    parser.add_argument("--file", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--expected")
    parser.add_argument("--target")
    parser.add_argument("--reason")
    args = parser.parse_args()
    doc = load(args.file) if args.file else export()
    result = plan(doc)
    if args.action != "plan" and not result["compatible"]:
        raise ValueError(
            "Cambio de contrato. Revisar migración, versión y regresiones antes de importar"
        )
    if args.action == "export":
        result = doc
    elif args.action == "import":
        if not args.file or not args.output:
            parser.error("Indicar --file y --output para importar sin sobrescribir")
        result = doc
    elif args.action in {"test", "describe"}:
        subprocess.run(
            [
                sys.executable,
                "-m",
                "scripts.semantic",
                "verify" if args.action == "test" else "describe",
            ],
            check=True,
        )
        return
    elif args.action in {"publish", "rollback"}:
        conf = {}
        if args.action == "rollback":
            if not (args.expected and args.target and args.reason):
                parser.error("Indicar --expected, --target y --reason")
            conf = dict(
                action="rollback", expected=args.expected, target=args.target, reason=args.reason
            )
        elif not args.file:
            parser.error("Publicar requiere el contrato --file")
        subprocess.run(
            [".venv-platform/bin/python", "-m", "scripts.semantic_order"],
            input=json.dumps(conf),
            text=True,
            check=True,
            timeout=2000,
        )
        return
    payload = json.dumps(result, sort_keys=True, indent=2, ensure_ascii=False, allow_nan=False)
    if args.output:
        with args.output.open("x") as stream:
            stream.write(payload + "\n")
    else:
        print(payload)


if __name__ == "__main__":
    main()
