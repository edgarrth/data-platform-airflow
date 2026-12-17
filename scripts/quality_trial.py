"""Ejecutar CRY-SFTP-01 con Airflow y un entorno financiero aislado."""

import argparse
import json
import os
import re
import subprocess
import time
from contextlib import ExitStack, closing
from datetime import datetime
from urllib.parse import quote
from uuid import UUID

import httpx

from scripts.demo import Airflow, exercise
from scripts.evidence import ROOT
from scripts.host_network import HOST
from scripts.quality_trial_source import DIMENSIONS
from scripts.status import COMPOSE

DAG = "settlements_silver"
ASSET = "edep_lake.edep.silver.settlements"
DELIVERY = ("sftp_arrival_discovery", "settlements_ingestion")
PUBLICATION = (
    "financial_reconciliation",
    "financial_gold_build",
    "metadata_inventory",
    "metadata_lineage_sync",
    "metadata_quality_sync",
    "metadata_governance_sync",
    "gold_iceberg_publication",
    "semantic_model_build",
    "semantic_publication",
)
OUTPUT = ROOT / "artifacts/quality/demo-quality-six.json"


class Trial:
    def __init__(self, mode, api, timeout):
        project = os.environ.get("COMPOSE_PROJECT_NAME", "")
        if not re.fullmatch(r"edep-test-[a-f0-9]{16}", project):
            raise ValueError("Se requiere un laboratorio de ensayo con release financiera activa")
        self.mode = mode
        self.compose = [*(HOST if mode == "host" else COMPOSE), "-p", project]
        self.project = project
        self.api = api
        self.timeout = timeout

    def command(self, *args, data=None):
        return subprocess.check_output(
            [*self.compose, *args], cwd=ROOT, input=data, text=True, timeout=120
        ).strip()

    def query(self, database, statement, **values):
        return self.command(
            "exec",
            "-T",
            "postgres-platform",
            "psql",
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            "postgres",
            "-d",
            database,
            *(arg for key, val in values.items() for arg in ("-v", f"{key}={val}")),
            data=statement,
        )

    def source(self, variant, sequence):
        args = ["-B", "-", variant, str(sequence)]
        source = (ROOT / "scripts/quality_trial_source.py").read_text()
        if self.mode == "host":
            from scripts.host_runtime import command, inspect_services

            cmd, env = command(inspect_services(), "seed", ["python", *args])
            data = subprocess.check_output(
                cmd, env=env, cwd=ROOT, input=source, text=True, timeout=120
            )
        else:
            data = self.command(
                "run",
                "--rm",
                "--no-deps",
                "-T",
                "--entrypoint",
                "python",
                "seed",
                *args,
                data=source,
            )
        return json.loads(data.splitlines()[-1])

    def capture(self, source):
        capture = self.query(
            "platform_control",
            """SELECT f.batch_id FROM control.file_registry f
               JOIN control.sftp_capture c USING(file_id)
               JOIN control.data_publication p ON p.batch_id=f.batch_id
               JOIN control.seed_manifest s ON s.seed_id=:'seed'
               WHERE f.source_id='sftp_settlements' AND right(f.remote_path,length(:'file')+1)
               ='/'||:'file' AND f.sha256=decode(:'sha256','hex')
               AND p.dataset='settlements' AND p.target_type='BRONZE' AND p.status='COMMITTED';""",
            **source,
        )
        return str(UUID(capture))

    def plan(self, capture, previous=None):
        data = self.query(
            "platform_control",
            """SELECT json_build_object('plan',p.plan_id,'gate',p.status,'candidate',p.candidate_id,
                      'batch',p.batch_id,'variant',p.variant,'iceberg_plan',s.silver_plan_id,
                      'silver_snapshot',c.snapshots->'settlements',
                      'rules',(SELECT json_agg(to_jsonb(q) ORDER BY q.dimension,q.rule_id,q.check_phase)
                               FROM ops_reporting.quality_rule_evaluation_detail q WHERE q.plan_id=p.plan_id),
                      'dimensions',(SELECT json_object_agg(h.dimension,h.status)
                                    FROM ops_reporting.quality_dimension_history h WHERE h.plan_id=p.plan_id))
               FROM control.quality_evaluation_plan p
               JOIN control.silver_quality_plan s ON s.quality_plan_id=p.plan_id
               LEFT JOIN control.silver_commit c ON c.plan_id=s.silver_plan_id
               WHERE p.batch_id=:'capture' AND p.status<>'OPEN'
                 AND p.previous_plan_id IS NOT DISTINCT FROM nullif(:'previous','')::uuid
               ORDER BY p.created_at DESC LIMIT 1;""",
            capture=capture,
            previous=previous or "",
        )
        return json.loads(data)

    def active(self):
        return json.loads(
            self.query(
                "warehouse",
                "SELECT json_build_object('semantic',semantic_release_id,'gold',gold_release_id,"
                "'digest',manifest_sha256) FROM semantic.release_context;",
            )
        )

    def approve(self, capture, previous, variant):
        self.query(
            "platform_control",
            """BEGIN;
               SET SESSION AUTHORIZATION quality_owner;
               INSERT INTO control.settlement_source_revision(capture_id,previous_quality_plan_id,variant)
               VALUES (:'capture',:'previous',:'variant');
               COMMIT;""",
            capture=capture,
            previous=previous,
            variant=variant,
        )

    def run_revision(self, variant, position, previous, expected):
        source = self.source(variant, position)
        exercise(self.api, DELIVERY, self.timeout)
        capture = self.capture(source)
        self.approve(capture, previous["plan"], variant)
        identity = self.api.run(DAG)
        path = f"/{DAG}/dagRuns/{quote(identity, safe='')}"
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            status = self.api.request("GET", path)["state"]
            if status in ("success", "failed"):
                break
            time.sleep(5)
        else:
            raise TimeoutError(f"Sin resultado de P11 para {variant}")
        plan = self.plan(capture, previous["plan"])
        if status != expected or (plan["gate"] == "APPROVED") != (expected == "success"):
            raise ValueError(f"Gate divergente para {variant}")
        if (plan["silver_snapshot"] is not None) != (expected == "success"):
            raise ValueError(f"Snapshot divergente para {variant}")
        tasks = self.api.request("GET", path + "/taskInstances")["task_instances"]
        task = next(t for t in tasks if t["task_id"] == "transform.stage_and_merge")
        if task["state"] != expected:
            raise ValueError("La tarea de transformación no acredita el gate")
        plan["source"] = source
        plan["airflow"] = {
            "dag": DAG,
            "run": identity,
            "task": task["task_id"],
            "url": f"http://127.0.0.1:8080/dags/{DAG}/runs/{quote(identity, safe='')}",
        }
        return plan

    def close_incidents(self, adverse, recovery):
        recovered = {
            ".".join((rule["rule_id"], rule["rule_version"], rule["check_phase"])): rule[
                "evaluation_id"
            ]
            for rule in recovery["rules"]
            if rule["status"] == "PASS"
        }
        pairs = {
            rule["evaluation_id"]: recovered[
                ".".join((rule["rule_id"], rule["rule_version"], rule["check_phase"]))
            ]
            for rule in adverse["rules"]
            if rule["status"] == "FAIL"
        }
        data = self.query(
            "platform_control",
            """BEGIN;
               SET SESSION AUTHORIZATION quality_steward;
               INSERT INTO control.incident_assignment(incident_id,incident_assignee_ref,severity,
                   observed_business_impact,target_resolution_at)
               SELECT evaluation_id,'finance_data','HIGH','Se bloqueó la revisión de liquidaciones',
                      clock_timestamp()+interval '1 day'
               FROM ops_reporting.quality_traceability WHERE plan_id=:'adverse' AND validation_status='FAIL';
               RESET SESSION AUTHORIZATION;
               SET SESSION AUTHORIZATION quality_owner;
               INSERT INTO control.incident_resolution(incident_id,recovery_evaluation_id,root_cause,corrective_action_ref)
               SELECT issue.incident_id,pair.value::uuid,'Defecto controlado en archivo de origen',:'recovery'
               FROM ops_reporting.quality_traceability issue
               JOIN jsonb_each_text(:'pairs'::jsonb) pair ON pair.key::uuid=issue.incident_id
               WHERE issue.plan_id=:'adverse' AND issue.validation_status='FAIL'
                 AND issue.incident_status='ASSIGNED';
               SELECT json_agg(incident_id ORDER BY incident_id) FROM ops_reporting.quality_traceability
               WHERE plan_id=:'adverse' AND incident_status='RESOLVED';
               COMMIT;""",
            adverse=adverse["plan"],
            recovery=recovery["plan"],
            pairs=json.dumps(pairs),
        )
        incidents = json.loads(data)
        if len(incidents or ()) != sum(rule["status"] == "FAIL" for rule in adverse["rules"]):
            raise ValueError("Los fallos medidos deben conservar su incidente y corrección")
        return incidents


def read_metadata(plans):
    from pe.axiz.pipelines.jobs.python.governance.catalog import Catalog

    password = (ROOT / ".secrets/platform/runtime/om_publish").read_bytes()
    with closing(Catalog(password=password, base="http://127.0.0.1:8585/api/v1/")) as catalog:
        for plan in plans:
            for rule in plan["rules"]:
                fqn = ASSET + ".edep_{rule_id}_{check_phase}_v{rule_version}".format(**rule)
                stamp = int(datetime.fromisoformat(rule["finished_at"]).timestamp() * 1000)
                results = catalog.get(
                    "dataQuality/testCases/testCaseResults/" + fqn,
                    startTs=stamp - 1,
                    endTs=stamp + 1,
                )["data"]
                status = {"PASS": "Success", "FAIL": "Failed"}.get(rule["status"], "Aborted")
                if not any(
                    row["timestamp"] == stamp
                    and row["testCaseStatus"] == status
                    and row["result"].startswith(f"evaluation_id={rule['evaluation_id']} ")
                    for row in results
                ):
                    raise ValueError(
                        "El catálogo no acredita la evaluación " + rule["evaluation_id"]
                    )
                rule["test_case_fqn"] = fqn


def preview(*, reveal=False):
    from pe.axiz.simulators.api.secure_preview.router import BASE, ORIGIN

    auth = ("masked", (ROOT / ".secrets/platform/source/masked").read_text())
    with httpx.Client(base_url=ORIGIN, trust_env=False) as client:
        if client.get(BASE + "/status").status_code != 401:
            raise ValueError("El visor permite acceso sin autenticación")
        data = client.get(BASE + "/status", auth=auth).raise_for_status().json()
        page = client.get(BASE, auth=auth).raise_for_status()
        if data["status"] != "READY" or "SYN-ACCT-********" not in page.text:
            raise ValueError("La release activa no presenta el campo enmascarado")
        if re.search(r"SYN-ACCT-[0-9]{8}", page.text):
            raise ValueError("El visor devolvió el campo en claro")
        checked = {"release": data["release_id"], "url": ORIGIN + BASE}
        if reveal:
            authorised = ("preview", (ROOT / ".secrets/platform/source/preview").read_text())
            display = client.get(BASE, auth=authorised, params={"limit": 1}).raise_for_status().text
            token = re.search(r'data-token="([^"]+)"', display)[1]
            record = re.search(r'data-record="([^"]+)"', display)[1]
            purpose = re.search(r'data-purpose="([^"]+)"', display)[1]
            response = (
                client.post(
                    BASE + "/reveal",
                    auth=authorised,
                    headers={"Origin": ORIGIN, "X-CSRF-Token": token},
                    json=dict(
                        settlement_id=record, release_id=data["release_id"], purpose_code=purpose
                    ),
                )
                .raise_for_status()
                .json()
            )
            if response["release_id"] != data["release_id"] or not re.fullmatch(
                r"SYN-ACCT-[0-9]{8}", response["value"]
            ):
                raise ValueError("La respuesta autorizada no corresponde a la release certificada")
            checked["audit_request_id"] = str(UUID(response["request_id"]))
        return checked


def grafana(plan):
    password = (ROOT / ".secrets/platform/runtime/grafana_admin").read_text()
    base = "http://127.0.0.1:3000"
    names = ("edep-data-quality", "edep-freshness-sla")
    with httpx.Client(
        base_url=base, auth=("admin", password), trust_env=False, timeout=20
    ) as client:
        for name in names:
            client.get("/api/dashboards/uid/" + name).raise_for_status()
        source = {"uid": "edep-postgres-ops", "type": "postgres"}
        identity = str(UUID(plan))
        query = (
            "SELECT dimension,status FROM ops_reporting.quality_demo_phase_matrix "
            f"WHERE plan_id='{identity}'::uuid ORDER BY dimension"
        )
        result = (
            client.post(
                "/api/ds/query",
                json={
                    "queries": [
                        dict(
                            refId="A",
                            datasource=source,
                            format="table",
                            rawQuery=True,
                            rawSql=query,
                        )
                    ]
                },
            )
            .raise_for_status()
            .json()["results"]["A"]
        )
        rows = result["frames"][0]["data"]["values"]
        measured = dict(zip(*rows, strict=True))
        if set(measured) != set(DIMENSIONS) or set(measured.values()) != {"PASS"}:
            raise ValueError("Grafana no acredita la medición de recuperación")
    return {name: base + "/d/" + name for name in names}


def run(trial, report):
    source = trial.source("baseline", 0)
    baseline = trial.plan(trial.capture(source))
    if set(baseline["dimensions"]) != set(DIMENSIONS) or set(baseline["dimensions"].values()) != {
        "PASS"
    }:
        raise ValueError("Baseline sin mediciones completas")
    previous = baseline
    before = trial.active()
    initial_preview = preview()
    if initial_preview["release"] != before["semantic"]:
        raise ValueError("El visor no corresponde a la versión semántica activa")
    report.update(
        baseline=baseline, initial_release=before, initial_preview=initial_preview, scenarios={}
    )
    for index, variant in enumerate((*DIMENSIONS, "multiple_defects", "identical_duplicate"), 1):
        expected = "success" if variant == "identical_duplicate" else "failed"
        old = trial.active()
        adverse = trial.run_revision(variant, 2 * index - 1, previous, expected)
        if variant in DIMENSIONS and adverse["dimensions"][variant] != "FAIL":
            raise ValueError(f"Falta un testigo negativo para {variant}")
        if (
            variant == "multiple_defects"
            and sum(s == "FAIL" for s in adverse["dimensions"].values()) < 2
        ):
            raise ValueError("La variante multidefecto requiere más de un fallo medido")
        if trial.active() != old or preview()["release"] != old["semantic"]:
            raise ValueError("Cambió el consumo antes de certificar la revisión")
        recovery = trial.run_revision("recovery", 2 * index, adverse, "success")
        if set(recovery["dimensions"].values()) != {"PASS"}:
            raise ValueError("La corrección no acreditó todas las dimensiones")
        incidents = trial.close_incidents(adverse, recovery) if expected == "failed" else []
        report["scenarios"][variant] = {
            "assertion_pass": True,
            "expected_p11_state": expected,
            "adverse": adverse,
            "recovery": recovery,
            "incidents": incidents,
            "active_before": old,
        }
        previous = recovery
    report["publication"] = [exercise(trial.api, [dag], trial.timeout) for dag in PUBLICATION]
    after = trial.active()
    if after["gold"] == before["gold"] or after["semantic"] == before["semantic"]:
        raise ValueError("La corrección no llegó al consumo certificado")
    plans = [
        baseline,
        *(item[key] for item in report["scenarios"].values() for key in ("adverse", "recovery")),
    ]
    read_metadata(plans)
    final_preview = preview(reveal=True)
    if final_preview["release"] != after["semantic"]:
        raise ValueError("El visor no consume la versión semántica recuperada")
    report.update(
        final_release=after,
        final_preview=final_preview,
        grafana=grafana(previous["plan"]),
        status="PASS",
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("compose", "host"), default="compose")
    parser.add_argument("--timeout", type=int, default=1800)
    args = parser.parse_args()
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    report = {"case": "CRY-SFTP-01", "status": "FAILED", "mode": args.mode}
    try:
        with ExitStack() as stack:
            client = stack.enter_context(
                httpx.Client(base_url="http://127.0.0.1:8080", trust_env=False, timeout=20)
            )
            api = Airflow(client)
            trial = Trial(args.mode, api, args.timeout)
            report["project"] = trial.project
            if api.request("GET", "/" + DAG)["is_paused"]:
                api.pause(DAG, False)
                stack.callback(api.pause, DAG, True)
            run(trial, report)
    finally:
        OUTPUT.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(OUTPUT.relative_to(ROOT))


if __name__ == "__main__":
    main()
