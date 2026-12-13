"""P11. Congelar entradas antes de abrir Bronze y consolidar mediciones persistidas."""

import hashlib
import json
from contextlib import closing
from dataclasses import asdict
from io import BytesIO
from uuid import NAMESPACE_URL, uuid4, uuid5

from pe.axiz.data_engineering.security.crypto import Original, RawContext
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .quality import Result, evaluate, load_rules
from .secure_csv import read_candidate


def receipt(conn, batch):
    with conn.cursor(row_factory=dict_row) as cur:
        row = cur.execute(
            """
            SELECT c.*, f.bytes, f.sha256, f.source_id, o.expected_window, o.deadline_at,
                   p.manifest_sha256,p.target_ref
            FROM control.sftp_capture c JOIN control.file_registry f USING(file_id)
            JOIN control.data_publication p USING(batch_id)
            JOIN control.sftp_observation o ON o.candidate_id=c.capture_id
            WHERE c.capture_id=%s AND p.dataset='settlements' AND p.target_type='BRONZE'
              AND p.status='COMMITTED' AND f.source_id='sftp_settlements'
        """,
            (batch,),
        ).fetchone()
    if row is None:
        raise ValueError("Sin captura Bronze confirmada")
    return row


def freeze(conn, row, catalog, variant, inputs, code_version, previous=None, *, run_id=None):
    plan = (
        uuid5(
            NAMESPACE_URL,
            json.dumps(["p11", str(row["capture_id"]), variant, run_id, str(previous)]),
        )
        if run_id
        else uuid4()
    )
    rules = load_rules(catalog)
    refs = {
        "manifest": row["target_ref"],
        "manifest_sha256": row["manifest_sha256"].hex(),
        "contract_version": row["contract_version"],
        "capture": str(row["capture_id"]),
        "ciphertext_sha256": row["ciphertext_sha256"].hex(),
        "inputs": inputs,
    }
    inserted = conn.execute(
        """
        INSERT INTO control.quality_evaluation_plan(plan_id,case_id,variant,layer,candidate_id,
            batch_id,business_date,input_refs,rules_sha256,code_version,expected_rules,
            gate_policy,previous_plan_id)
        VALUES (%s,'CRY-SFTP-01',%s,'SILVER',%s,%s,%s,%s,%s,%s,%s,'ALL_CRITICAL_AND_COVERAGE',%s) ON CONFLICT(plan_id) DO NOTHING
    """,
        (
            plan,
            variant,
            uuid4(),
            row["capture_id"],
            row["expected_window"],
            Jsonb(refs),
            hashlib.sha256(json.dumps(rules, sort_keys=True).encode()).digest(),
            code_version,
            Jsonb(rules),
            previous,
        ),
    )
    if not inserted.rowcount:
        existing = conn.execute(
            "SELECT input_refs,expected_rules,code_version FROM control.quality_evaluation_plan WHERE plan_id=%s",
            (plan,),
        ).fetchone()
        if existing != (refs, rules, code_version):
            raise ValueError("Intento reutilizado con entradas o reglas diferentes")
    return plan, rules


def protected_rows(s3, row, provider, field_version, *, max_bytes):
    uri = row["object_uri"]
    if (
        not uri.startswith("s3://bronze/payments/settlements/")
        or row["bytes"] > max_bytes
        or row["ciphertext_bytes"] > max_bytes + 2**20
    ):
        raise ValueError("Captura fuera del contrato")
    response = s3.get_object(Bucket="bronze", Key=uri.removeprefix("s3://bronze/"))
    with closing(response["Body"]) as stream:
        data = stream.read(row["ciphertext_bytes"] + 1)
    if (
        len(data) != row["ciphertext_bytes"]
        or hashlib.sha256(data).digest() != row["ciphertext_sha256"]
    ):
        raise ValueError("Integridad de captura inválida")
    context = RawContext(
        source_id=row["source_id"],
        capture_id=str(row["capture_id"]),
        profile_version=row["profile_version"],
        contract_version=row["contract_version"],
        keyset_version=row["keyset_version"],
    )
    return read_candidate(
        BytesIO(data), context, Original(row["bytes"], row["sha256"]), provider, field_version
    )


def persist(conn, plan, results, run_id, started, *, dag_id=None, task_id="evaluate"):
    with conn.transaction():
        conn.execute(
            "SELECT plan_id FROM control.quality_evaluation_plan WHERE plan_id=%s FOR UPDATE",
            (plan,),
        )
        existing = conn.execute(
            """SELECT evaluation_id,status,cause,total,evaluated,numerator,evidence,run_id
            FROM control.quality_result WHERE plan_id=%s""",
            (plan,),
        ).fetchall()
        saved = {row[0]: row[1:] for row in existing}
        for item in results:
            rule = item.rule
            result_id = uuid5(plan, json.dumps([rule[k] for k in ("id", "phase", "version")]))
            m = item.measure
            if result_id in saved:
                if saved[result_id] != (
                    item.status,
                    item.cause,
                    m.total if m else None,
                    m.evaluated if m else None,
                    m.errors if m else None,
                    m.details if m else {},
                    run_id,
                ):
                    raise ValueError("Resultado distinto para la misma evaluación")
                continue
            conn.execute(
                """
                INSERT INTO control.quality_result(evaluation_id,plan_id,rule_id,rule_version,dimension,
                    check_phase,status,cause,total,evaluated,numerator,threshold,evidence,executor,
                    dag_id,run_id,task_id,started_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'python',%s,%s,%s,%s)
            """,
                (
                    result_id,
                    plan,
                    rule["id"],
                    rule["version"],
                    rule["dimension"],
                    rule["phase"],
                    item.status,
                    item.cause,
                    m.total if m else None,
                    m.evaluated if m else None,
                    m.errors if m else None,
                    rule["max"],
                    Jsonb(m.details if m else {}),
                    dag_id,
                    run_id,
                    task_id,
                    started if m else None,
                ),
            )
            conn.execute(
                """
                INSERT INTO control.metadata_outbox(event_id,entity_key,event_type,payload)
                VALUES (%s,'silver.settlements','QUALITY_RESULT',%s)
            """,
                (result_id, Jsonb({"evaluation_id": str(result_id), "plan_id": str(plan)})),
            )


def close(conn, plan):
    with conn.transaction():
        row = conn.execute(
            """
            SELECT status,expected_rules FROM control.quality_evaluation_plan
            WHERE plan_id=%s FOR UPDATE
        """,
            (plan,),
        ).fetchone()
        if not row:
            raise ValueError("Plan inexistente")
        status, rules = row
        if status != "OPEN":
            return status
        stored = conn.execute(
            """
            SELECT rule_id,rule_version,check_phase,status,evaluated,total
              FROM control.quality_result WHERE plan_id=%s
        """,
            (plan,),
        ).fetchall()
        lookup = {(r, v, p): (s, n, total) for r, v, p, s, n, total in stored}
        ok = bool(rules) and len(lookup) == len(rules)
        for rule in rules:
            outcome, n, total = lookup.get(
                (rule["id"], rule["version"], rule["phase"]), (None, None, None)
            )
            if (
                not n
                or n != total
                or not (outcome == "PASS" or (outcome == "FAIL" and not rule["critical"]))
            ):
                ok = False
        status = "APPROVED" if ok else "BLOCKED"
        conn.execute(
            """
            UPDATE control.quality_evaluation_plan SET status=%s,closed_at=clock_timestamp() WHERE plan_id=%s
        """,
            (status, plan),
        )
        return status


def check(
    conn,
    s3,
    batch,
    provider,
    field_version,
    catalog,
    oracle,
    links,
    *,
    variant,
    run_id,
    code_version,
    max_bytes,
    previous=None,
    dag_id=None,
):
    row = receipt(conn, batch)
    digest = hashlib.sha256(
        json.dumps(
            {
                "oracle": {key: asdict(value) for key, value in oracle.items()},
                "links": {key: [asdict(x) for x in values] for key, values in links.items()},
            },
            sort_keys=True,
            default=str,
        ).encode()
    ).hexdigest()
    plan, rules = freeze(
        conn,
        row,
        catalog,
        variant,
        {"reference_sha256": digest, "field_version": field_version},
        code_version,
        previous,
        run_id=run_id,
    )
    started = conn.execute("SELECT clock_timestamp()").fetchone()[0]
    try:
        candidate = protected_rows(s3, row, provider, field_version, max_bytes=max_bytes)
    except Exception:
        results = [
            Result(rule, "NOT_EVALUATED", "PROTECTED_INPUT_UNAVAILABLE", None) for rule in rules
        ]
        persist(conn, plan, results, run_id, started, dag_id=dag_id)
        close(conn, plan)
        raise
    try:
        results = evaluate(rules, candidate, oracle, links, row["expected_window"])
    except Exception:
        results = [Result(rule, "ERROR", "EXECUTOR_ERROR", None) for rule in rules]
        persist(conn, plan, results, run_id, started, dag_id=dag_id)
        close(conn, plan)
        raise
    persist(conn, plan, results, run_id, started, dag_id=dag_id)
    status = close(conn, plan)
    return plan, status, candidate.records if status == "APPROVED" else ()
