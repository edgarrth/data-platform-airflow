"""Control finito de Flink. Nunca acepta comandos, rutas o nombres de clase del solicitante."""

import gzip
import hashlib
import json
import os
import re
import subprocess
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

import requests
from psycopg.types.json import Jsonb

from .flink_health import checkpoint

URL = "http://flink-jobmanager:8081"
JOBS = ("fraud_risk_live", "payment_correlation_live")
TERMINAL = {"FAILED", "FINISHED", "CANCELED"}
ACTIONS = {"START", "RESTART", "STOP_WITH_SAVEPOINT", "ROLLBACK", "UPDATE_RELEASE"}


def validate(conf):
    if set(conf) - {"job_key", "action", "expected_generation", "approval_id", "model_release"}:
        raise ValueError("Parámetros desconocidos")
    key = conf["job_key"]
    action = conf["action"]
    previous = conf["expected_generation"]
    if key not in JOBS or action not in ACTIONS or type(previous) is not int or previous < 0:
        raise ValueError("Orden de Flink inválida")
    approval = conf.get("approval_id")
    if action != "START" or previous or approval is not None:
        approval = str(UUID(str(approval)))
    model = conf.get("model_release", "PENDING_MODEL")
    if model != "PENDING_MODEL":
        if key != "fraud_risk_live":
            raise ValueError("Sólo fraude admite versión de modelo")
        model = str(UUID(model))
    elif action == "UPDATE_RELEASE":
        raise ValueError("Se requiere un artefacto M06 aprobado y compatible")
    return dict(
        job_key=key,
        action=action,
        expected_generation=previous,
        approval_id=approval,
        model_release=model,
    )


def verified_savepoint(db, key, generation, model, path):
    """El estado debe proceder de la misma generación y versión que se recupera."""
    prefix = f"s3://artifacts/savepoints/flink/{key}/{generation}/"
    if (
        not path
        or not re.fullmatch(re.escape(prefix) + r"savepoint-[a-zA-Z0-9_-]+/?", path)
        or not db.execute(
            """SELECT 1 FROM control.flink_operation s
          JOIN control.flink_approval a ON a.approval_id=s.approval_id AND a.job_key=s.job_key
           AND a.action=s.action AND a.expected_generation=%s AND a.valid_until>s.created_at
          JOIN control.flink_operation origin ON origin.job_key=s.job_key AND origin.generation=a.expected_generation
           AND origin.finished_at<=s.created_at AND origin.evidence->>'state'='RUNNING'
           AND origin.evidence->>'model_release'=%s
          WHERE s.job_key=%s AND s.savepoint_path=%s AND s.finished_at IS NOT NULL
           AND s.request_id IS NOT NULL AND s.action IN ('RESTART','STOP_WITH_SAVEPOINT','ROLLBACK','UPDATE_RELEASE')""",
            (generation, model, key, path),
        ).fetchone()
    ):
        raise ValueError("Savepoint sin procedencia autorizada para esta generación y modelo")


def acquire(db, order, run):
    order = validate(order)
    key = order["job_key"]
    expected = order["expected_generation"]
    action = order["action"]
    with db.transaction():
        old, job_id, status, savepoint, checkpoint, owner, live, fence = db.execute(
            """SELECT generation,job_id,state,savepoint_path,checkpoint_path,owner,lease_until>clock_timestamp(),fence
            FROM control.flink_job WHERE job_key=%s FOR UPDATE""",
            (key,),
        ).fetchone()
        if old != expected or (owner != run and live):
            raise ValueError("Generación obsoleta o lease vigente")
        if (
            order["approval_id"]
            and not db.execute(
                """SELECT 1 FROM control.flink_approval WHERE approval_id=%s AND job_key=%s
            AND action=%s AND expected_generation=%s AND model_release=%s AND valid_until>clock_timestamp()""",
                (order["approval_id"], key, action, old, order["model_release"]),
            ).fetchone()
        ):
            raise PermissionError("Orden no autorizada")
        current_model = db.execute(
            "SELECT model_release FROM control.flink_job WHERE job_key=%s", (key,)
        ).fetchone()[0]
        if action not in {"UPDATE_RELEASE", "ROLLBACK"} and current_model != order["model_release"]:
            raise ValueError("Se requiere transición aprobada de modelo")
        if action == "UPDATE_RELEASE" and (
            current_model == order["model_release"]
            or not db.execute(
                "SELECT 1 FROM ml_control.active WHERE model_id='transaction_fraud_detection' AND candidate_id=%s",
                (order["model_release"],),
            ).fetchone()
        ):
            raise ValueError("La nueva versión de fraude no está activa")
        if action != "START" and status != "RUNNING":
            raise ValueError("El trabajo no está activo")
        if action == "ROLLBACK":
            verified_savepoint(db, key, old - 1, order["model_release"], savepoint)
        if action == "START" and old and status == "STOPPED":
            verified_savepoint(db, key, old, order["model_release"], savepoint)
        new = old if action == "STOP_WITH_SAVEPOINT" else old + 1
        token = fence + int(owner != run)
        db.execute(
            """UPDATE control.flink_job SET owner=%s,fence=%s,lease_until=clock_timestamp()+interval '12 minutes' WHERE job_key=%s""",
            (run, token, key),
        )
        bound = db.execute(
            """INSERT INTO control.flink_operation(run_id,job_key,generation,action,approval_id)
            VALUES (%s,%s,%s,%s,%s) ON CONFLICT(run_id) DO UPDATE SET run_id=excluded.run_id
            WHERE flink_operation.job_key=excluded.job_key
              AND flink_operation.generation=excluded.generation
              AND flink_operation.action=excluded.action
              AND flink_operation.approval_id IS NOT DISTINCT FROM excluded.approval_id
              AND flink_operation.finished_at IS NULL RETURNING run_id""",
            (run, key, new, action, order["approval_id"]),
        ).fetchone()
        if not bound:
            raise ValueError("Ejecución de Flink ya finalizada o de otra orden")
        return dict(
            **order,
            run=run,
            fence=token,
            generation=new,
            previous_id=job_id,
            previous_savepoint=savepoint,
            checkpoint=checkpoint,
            state=status,
        )


def guard(db, op):
    if not db.execute(
        """SELECT 1 FROM control.flink_job WHERE job_key=%s AND owner=%s AND fence=%s
      AND lease_until>clock_timestamp() AND generation=%s FOR UPDATE""",
        (op["job_key"], op["run"], op["fence"], op["expected_generation"]),
    ).fetchone():
        raise RuntimeError("Orden sin lease válido")


def api(path, body=None):
    r = (
        requests.get(URL + path, timeout=10)
        if body is None
        else requests.post(URL + path, json=body, timeout=15)
    )
    r.raise_for_status()
    return r.json()


def active(key):
    jobs = [
        j
        for j in api("/jobs/overview")["jobs"]
        if j["name"].startswith(key + "-g") and j["state"] not in TERMINAL
    ]
    if len(jobs) > 1:
        raise RuntimeError("Más de un escritor para el job")
    return jobs[0] if jobs else None


def stop(db, op):
    job_id = op["previous_id"]
    path = f"s3://artifacts/savepoints/flink/{op['job_key']}/{op['expected_generation']}/"
    with db.transaction():
        guard(db, op)
        trigger, location = db.execute(
            """SELECT request_id,savepoint_path FROM control.flink_operation WHERE run_id=%s""",
            (op["run"],),
        ).fetchone()
        if location:
            return location
        if not trigger:
            job = active(op["job_key"])
            if not job or job["jid"] != job_id or job["state"] != "RUNNING":
                raise RuntimeError("Escritor distinto del autorizado")
            trigger = uuid4().hex
            db.execute(
                "UPDATE control.flink_operation SET request_id=%s WHERE run_id=%s",
                (trigger, op["run"]),
            )
            initial = True
        else:
            initial = False
    if initial:
        response = api(
            f"/jobs/{job_id}/stop", {"drain": False, "targetDirectory": path, "triggerId": trigger}
        )
        if response["request-id"] != trigger:
            raise RuntimeError("Identidad de savepoint inesperada")
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        result = api(f"/jobs/{job_id}/savepoints/{trigger}")
        if result["status"]["id"] == "COMPLETED":
            location = result["operation"].get("location", "")
            if not location.startswith(path) or ".." in location:
                raise RuntimeError("No se confirmó el savepoint")
            with db.transaction():
                guard(db, op)
                db.execute(
                    "UPDATE control.flink_operation SET savepoint_path=%s WHERE run_id=%s",
                    (location, op["run"]),
                )
            return location
        time.sleep(3)
    raise TimeoutError("Savepoint pendiente")


def submit(op, restore):
    python = "/opt/flink-client/bin/python"
    env = {
        "JAVA_HOME": "/opt/java/openjdk",
        "FLINK_HOME": "/opt/flink",
        "PYFLINK_CLIENT_EXECUTABLE": python,
        "PYFLINK_PYTHON": "/usr/local/bin/python3",
        "PATH": "/opt/flink-client/bin:/opt/java/openjdk/bin:/usr/bin:/bin",
        "HOME": os.environ["HOME"],
        "LANG": "C.UTF-8",
        "PYTHONNOUSERSITE": "1",
    }
    command = ["/opt/flink/bin/flink", "run", "-d", "-m", "flink-jobmanager:8081"]
    if restore:
        if not re.fullmatch(
            r"s3://artifacts/(?:checkpoints|savepoints)/flink/[a-zA-Z0-9_/-]+", restore
        ):
            raise ValueError("Origen de restauración inválido")
        command.extend(["-s", restore])
    command.extend(
        [
            "-py",
            "/opt/edep/jobs/flink/live.py",
            "--",
            "--job",
            op["job_key"],
            "--generation",
            str(op["generation"]),
        ]
    )
    with TemporaryDirectory() as folder:
        payload = op.get("_payload")
        if payload:
            path = Path(folder) / "approved.json.gz"
            path.write_bytes(payload)
            command.extend(["--bundle", str(path), "--sha256", hashlib.sha256(payload).hexdigest()])
        result = subprocess.run(
            command, env=env, check=True, capture_output=True, text=True, timeout=120
        )
    match = re.search(r"JobID ([a-f0-9]{32})", result.stdout)
    if not match:
        raise RuntimeError("CLI sin ACK de submit")
    return match[1]


def apply(db, op):
    key = op["job_key"]
    restore = None
    payload = None
    if op["model_release"] != "PENDING_MODEL" and op["action"] != "STOP_WITH_SAVEPOINT":
        from ..ml.worker import isolated

        approved = isolated("F01", dict(candidate=op["model_release"]))
        payload = gzip.compress(
            json.dumps(approved, sort_keys=True, allow_nan=False).encode(), mtime=0
        )
        if len(payload) > 32 * 1024**2:
            raise ValueError("Versión demasiado grande para distribución")
    if op["action"] != "START":
        restore = stop(db, op)
        if op["action"] == "STOP_WITH_SAVEPOINT":
            return dict(**op, savepoint=restore, job_id=None)
        if op["action"] == "ROLLBACK":
            restore = op["previous_savepoint"]
    elif op["expected_generation"]:
        restore = op["previous_savepoint"] if op["state"] == "STOPPED" else op["checkpoint"]
        if not restore:
            raise ValueError("Recuperación sin estado verificado")
    with db.transaction():
        guard(db, op)
        current = active(key)
        if current:
            if current["name"] != f"{key}-g{op['generation']}":
                raise ValueError("Otra generación activa")
            job_id = current["jid"]
        else:
            if api("/overview")["slots-available"] < 1:
                raise RuntimeError("No hay slots para el trabajo")
            job_id = submit(dict(op, _payload=payload) if payload else op, restore)
        db.execute(
            "UPDATE control.flink_operation SET job_id=%s WHERE run_id=%s", (job_id, op["run"])
        )
    return dict(**op, job_id=job_id, savepoint=restore)


def verify(op):
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        current = active(op["job_key"])
        if not op["job_id"] and not current:
            return dict(**op, verified_checkpoint=None)
        if (
            op["job_id"]
            and current
            and current["jid"] == op["job_id"]
            and current["name"] == f"{op['job_key']}-g{op['generation']}"
            and current["state"] == "RUNNING"
        ):
            latest = api("/jobs/" + op["job_id"] + "/checkpoints")["latest"]["completed"]
            path = checkpoint(op["job_key"], op["generation"], op["job_id"], latest, time.time())
            if path:
                return dict(**op, verified_checkpoint=path)
        time.sleep(3)
    raise TimeoutError("Falta confirmación del estado o checkpoint")


def persist(db, op):
    state = "RUNNING" if op["job_id"] else "STOPPED"
    with db.transaction():
        row = db.execute(
            "SELECT evidence FROM control.flink_operation WHERE run_id=%s FOR UPDATE", (op["run"],)
        ).fetchone()
        if row and row[0]:
            return row[0]
        guard(db, op)
        evidence = dict(
            job_key=op["job_key"],
            job_id=op["job_id"],
            generation=op["generation"],
            state=state,
            checkpoint=op["verified_checkpoint"],
            model_release=op["model_release"],
            restore_path=op.get("savepoint") if op["job_id"] else None,
        )
        db.execute(
            """UPDATE control.flink_job SET generation=%s,job_id=%s,state=%s,checkpoint_path=%s,model_release=%s,
            savepoint_path=coalesce((SELECT savepoint_path FROM control.flink_operation WHERE run_id=%s),savepoint_path),
            owner=NULL,lease_until=NULL WHERE job_key=%s""",
            (
                op["generation"],
                op["job_id"],
                state,
                op["verified_checkpoint"],
                op["model_release"],
                op["run"],
                op["job_key"],
            ),
        )
        db.execute(
            "UPDATE control.flink_operation SET finished_at=clock_timestamp(),evidence=%s WHERE run_id=%s",
            (Jsonb(evidence), op["run"]),
        )
        return evidence
