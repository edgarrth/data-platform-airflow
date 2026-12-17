"""Compila el registro en constantes de Airflow y en la tabla operativa del README."""

import argparse
import json

import yaml
from jsonschema import Draft202012Validator

from scripts.evidence import ROOT

FOLDER = ROOT / "pipelines/config"
MODULE = ROOT / "pipelines/src/pe/axiz/pipelines/_dag_registry.py"
START = "<!-- catalog:start -->"
END = "<!-- catalog:end -->"


def generate():
    registry = yaml.safe_load((FOLDER / "processing_registry.yaml").read_text())
    schema = json.loads((FOLDER / "processing_registry.schema.json").read_text())
    Draft202012Validator(schema).validate(registry)
    module = [
        '"""Constantes generadas por scripts.dag_catalog para el parser de Airflow."""',
        "",
        "# fmt: off",
        "TAGS = {",
    ]
    table = [
        START,
        "| Código y DAG | Dominio | Mallas | Modos | Motores | Disparadores | Capas | Finalidad |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for r in registry["dags"]:
        key = r["id"]
        tags = [key, *r["mesh"], "domain:" + r["domain"]]
        for field, prefix in (
            ("engine", "engine"),
            ("processing_mode", "mode"),
            ("trigger_type", "trigger"),
            ("layer", "layer"),
            ("source_system", "source"),
            ("capture_method", "capture"),
        ):
            tags.extend(f"{prefix}:{v}" for v in r.get(field, []))
        if len(tags) != len(set(tags)) or any(len(t) > 100 for t in tags):
            raise ValueError(key)
        module.append(f'    "{key}": {json.dumps(tags)},')
        name = r["dag_id"]
        columns = [
            f"{key} [{name}](http://127.0.0.1:8080/dags/{name})",
            r["domain"],
            *(
                ", ".join(r[field])
                for field in ("mesh", "processing_mode", "engine", "trigger_type", "layer")
            ),
            r["purpose"],
        ]
        table.append("| " + " | ".join(columns) + " |")
    module.extend(["}", "# fmt: on", ""])
    table.append(END)
    return "\n".join(module), "\n".join(table)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    module, table = generate()
    path = ROOT / "README.md"
    text = path.read_text()
    if text.count(START) != 1 or text.count(END) != 1:
        raise ValueError("Se requieren ambos delimitadores del catálogo")
    updated = text.split(START)[0] + table + text.split(END)[1]
    if args.write:
        path.write_text(updated)
        MODULE.write_text(module)
    elif updated != text or module != MODULE.read_text():
        raise SystemExit("Regenerar el catálogo con python -m scripts.dag_catalog --write")


if __name__ == "__main__":
    main()
