"""Comprueba el catálogo de Airflow con el parser y las dependencias fijadas."""

import os
from tempfile import TemporaryDirectory

from scripts.evidence import ROOT


def main():
    with TemporaryDirectory(prefix="edep-dag-imports-") as home:
        os.environ["AIRFLOW_HOME"] = home
        inspect()


def inspect():
    import yaml
    from airflow.dag_processing.dagbag import DagBag

    configured = yaml.safe_load((ROOT / "pipelines/config/processing_registry.yaml").read_text())
    expected = {entry["dag_id"] for entry in configured["dags"]}
    bag = DagBag(dag_folder=ROOT / "pipelines/dags", safe_mode=False)
    if bag.import_errors:
        raise ValueError("Errores al importar DAG: " + ", ".join(sorted(bag.import_errors)))
    actual = set(bag.dags)
    if actual != expected:
        raise ValueError("Inventario de DAG divergente " + ", ".join(sorted(actual ^ expected)))
    print(len(actual), "DAG importados en Airflow")


if __name__ == "__main__":
    main()
