"""Ensayo de reloj real. P30 observa SFTP y su Asset activa la recepción P01."""

import hashlib
import json
import time
from contextlib import closing
from datetime import date

from pe.axiz.simulators.generator.settlements import scenario, source_csv
from psycopg.rows import dict_row

from scripts.evidence import ROOT, record
from scripts.g0_custody import laboratory
from scripts.g0_rest import airflow, running_sources, save
from scripts.lakehouse.catalog import storage
from scripts.sftp_lab import connected, server

DISCOVERY = "sftp_arrival_discovery"
ARRIVAL = "settlements_ingestion"


def permissions(lab, conn, key):
    folder = lab.private / "airflow"
    save(
        folder / "SFTP_SETTLEMENTS",
        json.dumps(
            {
                "conn_type": "sftp",
                "host": "sftp",
                "port": 2222,
                "login": "collector",
                "extra": {
                    "no_host_key_check": False,
                    "allow_host_key_change": False,
                    "host_key": f"ssh-ed25519 {key.get_base64()}",
                    "look_for_keys": False,
                    "key_file": "/run/secrets/collector_key",
                },
            }
        ),
        shared=True,
    )
    conn.execute("""
        GRANT SELECT,INSERT,UPDATE ON control.sftp_observation,control.sftp_signal TO rest_ingest;
        GRANT SELECT,INSERT ON control.sftp_pending,control.file_registry,control.sftp_capture TO rest_ingest;
        GRANT INSERT ON control.crypto_operation,control.crypto_key_retention TO rest_ingest;
        GRANT SELECT ON control.crypto_key_registry TO rest_ingest;
    """)
    sts = storage(
        {
            "AccessKeyId": (lab.private / "access").read_text(),
            "SecretAccessKey": (lab.private / "secret").read_text(),
        },
        "sts",
    )
    creds = sts.assume_role(
        RoleArn="arn:aws:iam::123456789012:role/settlements",
        RoleSessionName="edep-p01",
        DurationSeconds=3600,
        Policy=json.dumps(
            {
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Action": ["s3:GetObject", "s3:PutObject"],
                        "Resource": ["arn:aws:s3:::bronze/payments/settlements/*"],
                    }
                ],
            }
        ),
    )["Credentials"]
    path = folder / "OBJECT_STORAGE"
    path.chmod(0o600)
    path.write_text(
        json.dumps(
            dict(
                conn_type="aws",
                host="rustfs",
                port=9000,
                login=creds["AccessKeyId"],
                password=creds["SecretAccessKey"],
                extra={"session_token": creds["SessionToken"]},
            )
        )
    )
    path.chmod(0o444)


def exercise(cli, conn):
    deadline = time.monotonic() + 150
    while time.monotonic() < deadline:
        dags = cli("dags", "list", "-o", "json", check=False)
        if DISCOVERY in dags and ARRIVAL in dags:
            break
        time.sleep(4)
    else:
        raise TimeoutError("No se registraron P30 y P01")
    for dag in (ARRIVAL, DISCOVERY):
        cli("dags", "unpause", dag)
    print("Sondeo real activo", flush=True)
    deadline = time.monotonic() + 510
    while time.monotonic() < deadline:
        rows = conn.execute("""
            SELECT status,stable_observation_count FROM control.sftp_observation WHERE current_generation
        """).fetchall()
        print("Observaciones", rows, flush=True)
        runs = json.loads(cli("dags", "list-runs", ARRIVAL, "-o", "json"))
        if any(r["state"] == "failed" for r in runs):
            raise RuntimeError("Falló P01")
        if any(r["state"] == "success" for r in runs):
            break
        if not rows or all(c < 2 for _, c in rows):
            polls = json.loads(cli("dags", "list-runs", DISCOVERY, "-o", "json"))
            if any(r["state"] == "failed" for r in polls):
                raise RuntimeError("Falló P30")
        time.sleep(12)
    else:
        raise TimeoutError("Sin recepción confirmada")
    for dag in (DISCOVERY, ARRIVAL):
        cli("dags", "pause", dag)
    run = next(r for r in runs if r["state"] == "success")
    identity = run.get("run_id") or run["dag_run_id"]
    tasks = json.loads(cli("tasks", "states-for-dag-run", ARRIVAL, identity, "-o", "json"))
    if not identity.startswith("asset_triggered__") or not all(
        t["state"] == "success" for t in tasks
    ):
        raise ValueError("La ejecución completa debe proceder del Asset de P30")
    return identity, tasks


def main():
    evidence = {"scope": "airflow_p30_p01_protected", "status": "FAIL"}
    try:
        with (
            laboratory() as lab,
            lab.connection("platform_control") as conn,
            lab.connection("warehouse") as warehouse,
            running_sources(lab, conn, warehouse) as (s3, _, _, _),
            server(lab.private, f"edep-keys-{lab.project.hex}_default") as key,
        ):
            permissions(lab, conn, key)
            original = source_csv(scenario(), date(2026, 1, 1))
            with (
                connected(lab.private, "depositor", key) as producer,
                producer.open("/inbound/settlements_20260101_001.csv", "wb") as out,
            ):
                out.write(original)
            identity, tasks = airflow(lab, scenario=lambda cli: exercise(cli, conn))
            with conn.cursor(row_factory=dict_row) as cur:
                row = cur.execute("""
                    SELECT o.stable_observation_count AS observations,
                    extract(epoch from o.last_counted_at-o.last_changed_at) AS quiet,
                    f.sha256 AS original,c.object_uri,c.ciphertext_sha256,c.ciphertext_bytes,
                    p.target_ref,p.manifest_sha256 FROM control.sftp_observation o
                    JOIN control.sftp_capture c ON o.candidate_id=c.capture_id
                    JOIN control.file_registry f USING(file_id)
                    JOIN control.data_publication p USING(batch_id)
                    WHERE o.status='RAW_COMMITTED'
                """).fetchone()
            if (
                not row
                or row["original"] != hashlib.sha256(original).digest()
                or row["quiet"] < 120
            ):
                raise ValueError("Evidencia de recepción insuficiente")
            for uri, digest in (
                ("object_uri", "ciphertext_sha256"),
                ("target_ref", "manifest_sha256"),
            ):
                with closing(
                    s3.get_object(Bucket="bronze", Key=row[uri].removeprefix("s3://bronze/"))[
                        "Body"
                    ]
                ) as stream:
                    data = stream.read()
                    if b"SYN-ACCT-" in data or hashlib.sha256(data).digest() != row[digest]:
                        raise ValueError("Contenido Bronze no protegido o inconsistente")
            evidence.update(
                airflow_run_id=identity,
                tasks=tasks,
                observations=row["observations"],
                quiet_seconds=float(row["quiet"]),
                ciphertext_bytes=row["ciphertext_bytes"],
                ciphertext_sha256=row["ciphertext_sha256"].hex(),
            )
        evidence["status"] = "PASS"
    finally:
        print("Evidencia", record("p30-p01", evidence).relative_to(ROOT))


if __name__ == "__main__":
    main()
