"""Valida los criterios de aceptación y la política de estabilidad SFTP."""

import argparse
from pathlib import Path

import yaml
from dotenv import dotenv_values
from pe.axiz.data_engineering.ingestion.sftp import Policy

from scripts.evidence import ROOT

PHASES = ("G0", "G1", "G2", "G3", "G4", "G4b", "G4c", "G5", "G6")
MATRIX = ROOT / "pipelines/config/acceptance_matrix.yaml"


def load_matrix(path: Path = MATRIX) -> list[dict]:
    """Exige identidad única y una regla común a las dos modalidades."""
    data = yaml.safe_load(path.read_text())
    if set(data) != {"design", "modes", "final_gate", "criteria"} or data["design"] != "2.13":
        raise ValueError("Cabecera de la matriz inválida")
    if data["modes"] != ["compose", "host"] or data["final_gate"] != "G6":
        raise ValueError("Se requieren ambas modalidades y repetición completa en G6")
    pending = {
        f"{prefix}-{n:02}"
        for prefix, total in (("AT", 209), ("FT", 72))
        for n in range(1, total + 1)
    }
    for row in data["criteria"]:
        if set(row) != {"id", "scenario", "expected", "first_check", "prerequisites"}:
            raise ValueError("Sólo se permiten criterios, sin resultados de ejecución")
        if row["id"] not in pending:
            raise ValueError(f"Identificador desconocido o duplicado {row['id']}")
        pending.remove(row["id"])
        if not all(isinstance(row[k], str) and row[k].strip() for k in ("scenario", "expected")):
            raise ValueError(f"Criterio incompleto {row['id']}")
        deps = row["prerequisites"]
        if not isinstance(deps, list) or not deps or len(set(deps)) != len(deps):
            raise ValueError(f"Prerrequisitos inválidos {row['id']}")
        for phase in [row["first_check"], *deps]:
            if phase not in PHASES or PHASES.index(phase) > PHASES.index(data["final_gate"]):
                raise ValueError(f"Fase incompatible {row['id']}")
    if pending:
        raise ValueError(f"Faltan {sorted(pending)}")
    return data["criteria"]


def main() -> None:
    argparse.ArgumentParser(description=__doc__).parse_args()
    settings = dotenv_values(ROOT / ".env.example")
    if (ROOT / ".env").is_file():
        settings.update(dotenv_values(ROOT / ".env"))
    Policy.from_settings({k: v for k, v in settings.items() if v is not None})
    rows = load_matrix()
    print(f"{len(rows)} criterios por modalidad")


if __name__ == "__main__":
    main()
