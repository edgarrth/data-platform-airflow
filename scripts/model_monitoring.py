"""Resumen de M08 y M09 sin predicciones individuales ni datos personales."""

import json
import subprocess
from collections import Counter

from scripts.evidence import ROOT, record
from scripts.status import COMPOSE

QUERY = """
BEGIN READ ONLY;
SELECT json_build_object(
 'model',model_id,'process',process,'at',as_of,'candidate',candidate_id,
 'policy',result->>'policy_version','state',result->>'state',
 'count',result->'count','coverage',result->'coverage','pending',result->'pending',
 'week_end',result->'week_end','psi',result->'psi'
)
FROM ml_control.evaluation
WHERE process IN ('M08','M09')
ORDER BY model_id,process,as_of,candidate_id;
COMMIT;
"""


def summarize(rows):
    counts = Counter()
    for row in rows:
        if not row["state"]:
            raise ValueError("Evaluación sin estado")
        counts[row["model"], row["process"], row["state"]] += 1
    return [
        dict(model=k[0], process=k[1], state=k[2], windows=n) for k, n in sorted(counts.items())
    ]


def main():
    raw = subprocess.check_output(
        [
            *COMPOSE,
            "exec",
            "-T",
            "postgres-platform",
            "psql",
            "-XAtq",
            "-U",
            "ingest",
            "-d",
            "platform_control",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            QUERY,
        ],
        timeout=60,
        text=True,
    )
    rows = [json.loads(line) for line in raw.splitlines()]
    if not rows:
        raise SystemExit("No hay evaluaciones registradas")
    summary = summarize(rows)
    print(json.dumps(summary, indent=2))
    print(record("model-monitoring", dict(summary=summary, evaluations=rows)).relative_to(ROOT))


if __name__ == "__main__":
    main()
