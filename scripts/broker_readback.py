"""Comprueba los bytes de Kafka y Bronze sin alterar offsets de Spark."""

import argparse
import os
import re

from scripts.evidence import ROOT, record
from scripts.financial_trial import probe


def observe(mode, project):
    source = (ROOT / "tests/integration/streaming/broker_replay.py").read_text()
    proof = probe(mode, project, source, timeout=420, stream=True)
    partitions = proof["partitions"]
    if (
        proof["status"] != "PASS"
        or proof["archive_only"]
        or proof["verified"] <= 0
        or proof["verified"] != sum(row["verified"] for row in partitions)
        or len({(row["topic"], row["partition"]) for row in partitions}) != len(partitions)
    ):
        raise ValueError("La relectura de Kafka no concilia los rangos de Bronze")
    return dict(mode=mode, project=project, **proof)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("compose", "host"), required=True)
    args = parser.parse_args()
    project = os.getenv("COMPOSE_PROJECT_NAME", "")
    if not re.fullmatch(r"edep-test-[a-f0-9]{16}", project):
        raise ValueError("Se requiere un proyecto aislado de G6")
    print(record("broker-readback", observe(args.mode, project)).relative_to(ROOT))


if __name__ == "__main__":
    main()
