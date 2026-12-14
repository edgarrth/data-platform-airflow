"""G6. Ejecutar el historial sólo con Gold vigente y medir dos ajustes independientes."""

import json
import subprocess
from collections import defaultdict
from pathlib import Path
from uuid import UUID

from scripts.evidence import ROOT

TRAINING = ("credit_risk_training", "transaction_fraud_training", "merchant_risk_training")
FAMILIES = {"credit", "merchant", "fraud"}
CUTS = ("P06", "P07", "P09", "P27", "P16", "P26", "M01")
STAGES = (
    ("reference_data_processing", "disputes_silver"),
    ("financial_gold_build",),
    ("gold_iceberg_publication",),
)
QUERY = """
BEGIN READ ONLY;
SELECT json_build_object(
    'datasets',(SELECT json_object_agg(step,dataset_id) FROM ml_control.dataset),
    'cuts',(SELECT count(*) FROM ml_control.dataset),
    'gold',(SELECT refs->>'gold_release_id' FROM ml_control.dataset WHERE step='M01'),
    'active',(SELECT count(*) FROM ml_control.activation),
    'trials',(SELECT json_agg(json_build_object(
        'candidate',c.candidate_id,'family',c.manifest->>'family','dataset',c.dataset_id,
        'sha256',encode(c.sha256,'hex'),'artifact_sha256',c.manifest->'artifact'->>'sha256',
        'environment',c.manifest->'environment','threshold',c.manifest->'threshold',
        'training',c.manifest->'training_rows','calibration',c.manifest->'calibration_rows',
        'decision',v.decision,'policy',v.policy_version,'validation',v.validation_id,
        'metrics',v.metrics-'latency_ms_per_row'-'digest') ORDER BY c.trained_at)
        FROM ml_control.candidate c LEFT JOIN ml_control.validation v USING(candidate_id))
);
ROLLBACK;
"""


NULL_PROJECTION = """
BEGIN;
INSERT INTO ml_control.evaluation(model_id,process,as_of,candidate_id,result)
SELECT model_id,'G6_NULL_PROBE',transaction_timestamp(),candidate_id,'{"state":"INSUFFICIENT_DATA","count":0}'::jsonb
FROM ml_control.candidate ORDER BY candidate_id LIMIT 1;
SET LOCAL ROLE grafana_reader;
SELECT count(*)=1 AND bool_and(result->>'state'='INSUFFICIENT_DATA' AND
    NOT EXISTS (SELECT FROM unnest(ARRAY['auc','ap','gini','ks','precision','recall','fpr','f1',
        'brier','log_loss','tn','tp','fn','fp','calibration','accuracy','decision_rate']) AS m(k)
        WHERE result->>m.k IS NOT NULL))
FROM ops_reporting.ml_evaluation WHERE process='G6_NULL_PROBE' AND as_of=transaction_timestamp();
ROLLBACK;
"""


def reproducible(report, gold):
    if (
        "error" in report
        or report.get("status") != "PASS"
        or report.get("active") != 0
        or report.get("gold") != gold
    ):
        return False
    cuts = report["datasets"]
    if (
        set(cuts) != set(CUTS)
        or len(set(cuts.values())) != report["cuts"]
        or report["cuts"] != len(CUTS)
    ):
        return False
    trials = report.get("trials") or []
    if len(trials) != 6 or any(
        len({UUID(t[k]) for t in trials}) != 6 for k in ("candidate", "validation")
    ):
        return False
    groups = defaultdict(list)
    for t in trials:
        if not (
            t["dataset"] == cuts["M01"]
            and t["sha256"] == t["artifact_sha256"]
            and len(bytes.fromhex(t["sha256"])) == 32
            and t["environment"]
            and t["policy"]
            and min(t["training"], t["calibration"]) > 0
            and t["metrics"]["state"] == "EVALUATED"
            and t["decision"] in {"APPROVED", "REJECTED"}
        ):
            return False
        groups[t["family"]].append(
            {
                k: t[k]
                for k in (
                    "threshold",
                    "environment",
                    "policy",
                    "decision",
                    "metrics",
                    "training",
                    "calibration",
                )
            }
        )
    return set(groups) == FAMILIES and all(
        len(rows) == 2 and rows[0] == rows[1] for rows in groups.values()
    )


def run(platform, invoke, evidence, dc, mode, project):
    result = dict(status="FAILED", completed=[])
    stage = "history"
    try:

        def execute(names, history=False):
            opts = ["--risk-history"] if history else []
            invoke([platform, "-u", "-m", "scripts.demo", "--timeout", "1600", *opts, *names], 1800)
            result["completed"].append(list(names))

        for names in STAGES:
            stage = "risk_history:" + "+".join(names)
            print(stage, flush=True)
            execute(names, True)
        stage = "governance"
        invoke(
            [
                "make",
                "demo-governance",
                "PLATFORM_PYTHON=" + str(platform),
                "WORKER_PYTHON=" + str(ROOT / ".venv-g0/bin/python"),
            ],
            500,
        )
        result["governance"] = True
        stage = "ml_feature_build"
        execute([stage])
        for i in (1, 2):
            stage = "training-" + str(i)
            print(stage, flush=True)
            execute(TRAINING)
        stage = "ml_model_validation"
        execute([stage])
        result.update(
            json.loads(
                invoke(
                    [
                        *dc,
                        "exec",
                        "-T",
                        "postgres-platform",
                        "psql",
                        "-U",
                        "postgres",
                        "-d",
                        "platform_control",
                        "-XAtq",
                        "-v",
                        "ON_ERROR_STOP=1",
                        "-c",
                        QUERY,
                    ]
                )
            )
        )
        stage = "null_projection"
        result["null_projection"] = (
            invoke(
                [
                    *dc,
                    "exec",
                    "-T",
                    "postgres-platform",
                    "psql",
                    "-U",
                    "postgres",
                    "-d",
                    "platform_control",
                    "-XAtq",
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-c",
                    NULL_PROJECTION,
                ]
            ).strip()
            == "t"
        )
        stage = "independent_fixtures"
        invoke(
            [
                "env",
                "PYTHONPATH=" + str(ROOT / "artifacts/ml-deps") + ":pipelines/src:simulators/src",
                "EDEP_ML=ml",
                "OMP_NUM_THREADS=1",
                "OPENBLAS_NUM_THREADS=1",
                str(ROOT / ".venv-g0/bin/python"),
                "-m",
                "pytest",
                "-q",
                "tests/integration/ml/metrics.py",
                "--junitxml=" + str(Path(evidence) / "ml-fixtures.xml"),
            ],
            450,
        )
        stage = "metric_oracle"
        result["verified"] = json.loads(
            invoke(
                [
                    platform,
                    "-m",
                    "scripts.financial_trial",
                    "--mode",
                    mode,
                    "--project",
                    project,
                    "--metrics",
                ],
                950,
            )
        )
        result["status"] = "PASS"
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        result.update(status="FAILED", stage=stage, error=type(exc).__name__)
        print(stage, type(exc).__name__, flush=True)
    (Path(evidence) / "risk.json").write_text(json.dumps(result, indent=2) + "\n")
