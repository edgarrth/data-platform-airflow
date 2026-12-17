"""Ejecución CPU aislada. El proceso sólo recibe identificadores y fecha de corte."""

import json
import sys
from pathlib import Path

from ...spark.runtime import control
from .lifecycle import activate, monitor
from .training import train, validate


def run(db, code, params):
    if code in ("M02", "M03", "M04"):
        return train(
            db,
            {"M02": "credit", "M03": "fraud", "M04": "merchant"}[code],
            params["dataset"],
            params["run"],
        )
    if code == "F01":
        from .realtime import bundle

        return bundle(db, params["candidate"])
    if code == "M05":
        return [validate(db, key) for key in params["candidates"]]
    if code == "M06":
        return activate(db, params["approval_id"])
    if code == "M07_RESOLVE":
        from .prediction_resolution import recalculate

        return recalculate(db, params["approval_id"])
    if code in ("M07", "M08", "M09"):
        return monitor(db, code, params["cutoff"])
    raise ValueError("Proceso ML no permitido")


if __name__ == "__main__":
    with control() as connection:
        result = run(connection, sys.argv[1], json.loads(sys.stdin.read()))
    Path(sys.argv[2]).write_text(json.dumps(result, allow_nan=False))
