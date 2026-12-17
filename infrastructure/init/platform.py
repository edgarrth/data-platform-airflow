"""Inicialización de los recursos de la plataforma sin cargar datos de negocio."""

import json
import os
from pathlib import Path
from uuid import UUID

from pe.axiz.pipelines.jobs.python.bronze_paths import BATCH_ROOTS, HISTORY_ROOTS
from psycopg import sql

from infrastructure.init import events
from infrastructure.init.crypto import provision
from infrastructure.init.migrate import migrate
from infrastructure.init.roles import PREVIEW_ROLES, ensure_incident_roles, ensure_preview_roles
from infrastructure.init.runtime import kafka, mongo, pg, secret
from infrastructure.init.storage import empty_project, ensure_buckets
from scripts.lakehouse import catalog


def role(db, name, credential=None, *, replication=False):
    flags = db.execute(
        "SELECT rolcanlogin,rolsuper,rolcreatedb,rolcreaterole,rolreplication,rolbypassrls FROM pg_roles WHERE rolname=%s",
        (name,),
    ).fetchone()
    if flags:
        if flags != (True, False, False, False, replication, False):
            raise PermissionError(f"Rol incompatible {name}")
        return
    password = db.pgconn.encrypt_password(
        secret(credential or name).encode(), name.encode(), b"scram-sha-256"
    )
    db.execute(
        sql.SQL("CREATE ROLE {} LOGIN {} PASSWORD {}").format(
            sql.Identifier(name),
            sql.SQL("REPLICATION" if replication else "NOREPLICATION"),
            sql.Literal(password.decode()),
        )
    )


def databases():
    with pg("postgres", "postgres", "pg_admin") as admin:
        ensure_incident_roles(admin)
        ensure_preview_roles(admin, {name: secret(name) for name in PREVIEW_ROLES})
        for name, key in [
            ("openmetadata_user", "om_db"),
            ("polaris", "jdbc"),
            ("ingest", None),
            ("stream_writer", None),
            ("publisher", None),
            ("semantic_publisher", None),
            ("semantic_reader", None),
            ("delivery_reader", None),
            ("ml_validator", None),
            ("delivery_operator", None),
            ("operations_approver", None),
            ("alert_dispatcher", None),
            ("alert_receiver", None),
            ("alert_callback", None),
            ("grafana_reader", "metrics"),
        ]:
            role(admin, name, key)
        for owner in ("semantic_owner", "backup_operator"):
            if not admin.execute("SELECT 1 FROM pg_roles WHERE rolname=%s", (owner,)).fetchone():
                admin.execute(sql.SQL("CREATE ROLE {} NOLOGIN").format(sql.Identifier(owner)))
            if admin.execute(
                """SELECT rolcanlogin OR rolsuper OR rolcreaterole OR rolcreatedb OR rolbypassrls
                   FROM pg_roles WHERE rolname=%s""",
                (owner,),
            ).fetchone()[0]:
                raise PermissionError("Rol técnico no permitido")
        admin.execute("""
            REVOKE CONNECT ON DATABASE postgres,template1,template0 FROM PUBLIC;
            ALTER ROLE semantic_reader SET default_transaction_read_only=on;
            ALTER ROLE semantic_reader SET statement_timeout='5s';
            ALTER ROLE semantic_reader SET search_path=pg_catalog,semantic;
        """)
        for db, owner in {
            "platform_control": "postgres",
            "warehouse": "postgres",
            "openmetadata_db": "openmetadata_user",
            "polaris": "polaris",
        }.items():
            current = admin.execute(
                "SELECT pg_get_userbyid(datdba) FROM pg_database WHERE datname=%s", (db,)
            ).fetchone()
            if not current:
                admin.execute(
                    sql.SQL("CREATE DATABASE {} OWNER {}").format(
                        sql.Identifier(db), sql.Identifier(owner)
                    )
                )
            elif current[0] != owner:
                raise PermissionError(f"Propietario divergente en {db}")
            admin.execute(
                sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC").format(sql.Identifier(db))
            )
    with pg("polaris", "postgres", "pg_admin") as catalog_db:
        catalog_db.execute(
            "CREATE SCHEMA IF NOT EXISTS polaris_schema AUTHORIZATION polaris; ALTER ROLE polaris IN DATABASE polaris SET search_path TO polaris_schema"
        )
    with pg("source", "postgres", "source_admin") as db:
        migrate(db)
        for name in ("source_seed", "source_cdc", "master_reader"):
            role(db, name, replication=name != "source_seed")
        db.execute("""
            REVOKE ALL ON DATABASE source FROM PUBLIC;
            GRANT CONNECT ON DATABASE source TO source_seed,source_cdc,master_reader;
            GRANT TEMPORARY ON DATABASE source TO source_seed;
            GRANT USAGE ON SCHEMA payments TO source_seed,source_cdc,master_reader;
            GRANT SELECT,INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA payments TO source_seed;
            GRANT SELECT ON payments.credit_exposure_history,payments.credit_installments,payments.merchant_obligations,payments.risk_seed TO master_reader;
            GRANT SELECT ON payments.customers,payments.cards,payments.merchants,payments.terminals,payments.authorizations TO master_reader;
            GRANT SELECT ON payments.customers,payments.merchants,payments.authorizations TO source_cdc;
        """)
        if not db.execute("SELECT 1 FROM pg_publication WHERE pubname='edep_source'").fetchone():
            db.execute("""ALTER TABLE payments.customers REPLICA IDENTITY FULL;
                ALTER TABLE payments.merchants REPLICA IDENTITY FULL;
                ALTER TABLE payments.authorizations REPLICA IDENTITY FULL;
                CREATE PUBLICATION edep_source FOR TABLE payments.customers,payments.merchants,payments.authorizations""")
        tables = db.execute(
            "SELECT schemaname,tablename FROM pg_publication_tables WHERE pubname='edep_source'"
        ).fetchall()
        if set(tables) != {
            ("payments", table) for table in ("customers", "merchants", "authorizations")
        }:
            raise ValueError("Publicación CDC incompatible")


def grant(control):
    with control.transaction():
        control.execute(Path(__file__).with_name("grafana_readonly.sql").read_text())
        control.execute(Path(__file__).with_name("delivery_privileges.sql").read_text())
        control.execute(Path(__file__).with_name("ml_privileges.sql").read_text())
    control.execute("""
        GRANT TEMPORARY ON DATABASE platform_control TO stream_writer;
        GRANT CONNECT ON DATABASE platform_control TO ingest,stream_writer,grafana_reader,publisher;
        GRANT USAGE ON SCHEMA control TO ingest,stream_writer,publisher;
        GRANT SELECT,INSERT,UPDATE ON control.data_batch,control.pipeline_checkpoint,control.sftp_observation,control.sftp_signal TO ingest;
        GRANT SELECT,INSERT ON control.data_publication,control.extraction_window,control.sftp_pending,control.file_registry,control.sftp_capture TO ingest;
        GRANT INSERT ON control.metadata_outbox,control.source_ingestion_observation,control.crypto_operation,control.crypto_key_retention TO ingest;
        GRANT SELECT(batch_id,attempt_id,route) ON control.source_ingestion_observation TO ingest;
        GRANT SELECT ON control.crypto_key_registry TO ingest;
        GRANT SELECT,INSERT ON control.poll_version,control.poll_history,control.replay_result TO ingest;
        GRANT SELECT ON control.replay_input TO ingest;
        GRANT CONNECT ON DATABASE platform_control TO operations_approver;
        GRANT USAGE ON SCHEMA control,ops_reporting TO operations_approver;
        GRANT SELECT ON ops_reporting.operations TO operations_approver;
        GRANT INSERT(request_id,interval_start,interval_end,batch_id,manifest_sha256,contract_version)
            ON control.replay_input TO operations_approver;
        GRANT INSERT(request_id,dataset,interval_start,interval_end,previous_gold,bronze_cut,merchant_window,valid_until)
            ON control.historical_publication_approval TO operations_approver;
        GRANT INSERT(approval_id,scope,dry_run_id,inventory_sha256,valid_until)
            ON control.maintenance_retention_approval TO operations_approver;
        REVOKE UPDATE ON control.stream_delivery FROM stream_writer;
        GRANT SELECT,INSERT ON control.stream_delivery TO stream_writer;
        REVOKE UPDATE ON control.stream_window FROM stream_writer;
        GRANT SELECT,INSERT ON control.stream_window TO stream_writer;
        GRANT UPDATE(record_count,offsets,closed_at,reason,notified_at)
            ON control.stream_window TO stream_writer;
        GRANT EXECUTE ON FUNCTION control.expire_stream_windows(integer) TO ingest,stream_writer;
        GRANT SELECT ON control.stream_delivery,control.stream_window TO ingest;
        GRANT SELECT,INSERT,UPDATE ON control.transport_outbox,control.engine_heartbeat TO stream_writer;
        GRANT SELECT ON control.engine_heartbeat TO ingest;
        GRANT SELECT,UPDATE(owner,claimed_at,claim_epoch,dispatched_at,quarantined_at,failure_reason) ON control.transport_outbox TO ingest;
        GRANT INSERT ON control.transport_claim_history TO ingest;
        GRANT SELECT,INSERT ON control.cdc_change,control.cdc_validation,control.component_observation TO ingest;
        GRANT SELECT,INSERT,UPDATE(status,closed_at) ON control.quality_evaluation_plan TO ingest;
        GRANT SELECT,INSERT ON control.quality_result,control.silver_quality_plan TO ingest;
        GRANT USAGE ON SCHEMA ops_reporting TO ingest;
        GRANT SELECT ON ops_reporting.quality_coverage TO ingest;
        GRANT SELECT ON control.seed_manifest TO ingest;
        GRANT SELECT,INSERT,UPDATE ON control.mesh_run TO ingest;
        GRANT SELECT,INSERT,UPDATE(resolved_at,acknowledged_at) ON control.alert_event TO ingest;
        GRANT EXECUTE ON FUNCTION control.apply_retention(uuid) TO ingest;
        GRANT SELECT,INSERT ON control.operation_report,control.lab_experiment TO ingest;
        GRANT SELECT,INSERT,UPDATE(emitted_at) ON control.risk_publication TO ingest;
        GRANT SELECT,INSERT ON control.catalog_attestation,control.catalog_evidence,control.release_delivery TO ingest;
        GRANT SELECT,UPDATE(status,retry_count,next_retry_at,last_error) ON control.metadata_outbox TO ingest;
        GRANT SELECT,INSERT ON control.financial_reconciliation,control.gold_candidate TO ingest;
        GRANT UPDATE(emitted_at) ON control.financial_reconciliation TO ingest;
        GRANT UPDATE(snapshots,counts,verification,built_at) ON control.gold_candidate TO ingest;
        GRANT SELECT,INSERT ON control.silver_plan,control.silver_commit,control.silver_rejection TO ingest;
        GRANT UPDATE(emitted_at) ON control.silver_commit TO ingest;
        GRANT UPDATE(comparison,emitted_at) ON control.cdc_validation TO ingest;
        GRANT SELECT,UPDATE ON control.flink_job TO ingest;
        GRANT SELECT,INSERT,UPDATE ON control.flink_operation TO ingest;
        GRANT SELECT ON control.flink_approval TO ingest;
        GRANT USAGE ON SCHEMA control TO backup_operator;
        GRANT SELECT ON control.flink_job,control.flink_operation TO backup_operator;
        GRANT SELECT (approval_id),INSERT ON control.flink_approval TO backup_operator;
        GRANT SELECT,INSERT,UPDATE ON control.seed_manifest TO publisher;
    """)


def session(admin, name, bucket_prefixes, *, orphan_cleanup=False):
    sts = catalog.storage(admin, "sts")
    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": ["s3:GetObject", "s3:PutObject"],
                "Resource": ["arn:aws:s3:::" + path + "/*" for path in bucket_prefixes],
            }
        ],
    }
    if name == "profile_reader":
        policy["Statement"][0]["Action"] = ["s3:GetObject"]
    if orphan_cleanup:
        policy["Statement"][0]["Action"] = ["s3:GetObject", "s3:DeleteObject"]
    if name == "lab_reader":
        policy["Statement"][0]["Action"] = ["s3:GetObject"]
        policy["Statement"].append(
            {
                "Effect": "Allow",
                "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
                "Resource": ["arn:aws:s3:::format-lab", "arn:aws:s3:::lakehouse"],
            }
        )
    if name in ("flink", "spark", "lab"):
        policy["Statement"][0]["Action"] += [
            "s3:DeleteObject",
            "s3:AbortMultipartUpload",
            "s3:ListMultipartUploadParts",
        ]
        policy["Statement"].append(
            {
                "Effect": "Allow",
                "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
                "Resource": ["arn:aws:s3:::artifacts"]
                if name == "flink"
                else ["arn:aws:s3:::format-lab"]
                if name == "lab"
                else ["arn:aws:s3:::lakehouse"],
            }
        )
    if name == "ingest":
        policy["Statement"].append(
            {
                "Effect": "Allow",
                "Action": ["s3:GetObject"],
                "Resource": [
                    "arn:aws:s3:::bronze/stream/*",
                    "arn:aws:s3:::bronze/documents/*",
                    "arn:aws:s3:::bronze/reference/risk/*",
                ],
            }
        )
    credentials = sts.assume_role(
        RoleArn="arn:aws:iam::123456789012:role/" + name,
        RoleSessionName="edep-" + name,
        DurationSeconds=43200,
        Policy=json.dumps(policy),
    )["Credentials"]
    return dict(
        conn_type="aws",
        host="rustfs",
        port=9000,
        login=credentials["AccessKeyId"],
        password=credentials["SecretAccessKey"],
        extra={"session_token": credentials["SessionToken"]},
    )


def grant_semantic(warehouse):
    warehouse.execute("""
    GRANT CONNECT ON DATABASE warehouse TO semantic_reader,semantic_publisher;
    GRANT USAGE ON SCHEMA semantic TO semantic_reader,semantic_publisher,semantic_owner;
    GRANT USAGE ON SCHEMA semantic TO publisher;
    GRANT SELECT(semantic_release_id,gold_release_id) ON semantic.release_context TO publisher;
    GRANT USAGE ON SCHEMA semantic_candidate TO semantic_publisher,semantic_owner;
    GRANT USAGE ON SCHEMA semantic_source TO semantic_owner;
    GRANT SELECT ON ALL TABLES IN SCHEMA semantic_source TO semantic_owner;
    GRANT USAGE ON SCHEMA ops TO semantic_publisher;
    GRANT SELECT ON ops.active_release,ops.gold_release,ops.publication_ledger TO semantic_publisher;
    GRANT SELECT,INSERT ON ops.semantic_release_ledger,ops.semantic_manifest,
        ops.active_semantic_release,ops.semantic_proposal TO semantic_publisher;
    GRANT SELECT,INSERT(run_id,source_release_id,target_release_id,reason)
        ON ops.semantic_rollback TO semantic_publisher;
    GRANT UPDATE(status,committed_at) ON ops.semantic_release_ledger TO semantic_publisher;
    GRANT UPDATE(tests,catalog,validated_at,published_at,acknowledged_at)
        ON ops.semantic_manifest TO semantic_publisher;
    GRANT UPDATE(semantic_release_id) ON ops.active_semantic_release,ops.semantic_proposal TO semantic_publisher;
    """)
    from pe.axiz.pipelines.jobs.python.semantic.model import RISK_VIEWS, VIEWS

    available = {**VIEWS, **RISK_VIEWS}
    for schema, views in (
        ("semantic", [*available, "release_context"]),
        ("semantic_candidate", available),
    ):
        for name in views:
            view = sql.Identifier(schema, name)
            warehouse.execute(sql.SQL("ALTER VIEW {} OWNER TO semantic_owner").format(view))
            warehouse.execute(sql.SQL("GRANT SELECT ON {} TO semantic_publisher").format(view))
            if schema == "semantic":
                warehouse.execute(sql.SQL("GRANT SELECT ON {} TO semantic_reader").format(view))


def main():
    databases()
    catalog.STORAGE = "http://rustfs:9000"
    admin = {"AccessKeyId": secret("access"), "SecretAccessKey": secret("secret")}
    root = catalog.storage(admin)
    ensure_buckets(root)
    with (
        pg("platform_control", "postgres", "pg_admin") as control,
        pg("warehouse", "postgres", "pg_admin") as warehouse,
    ):
        migrate(control)
        migrate(warehouse)
        grant(control)
        control.execute(Path(__file__).with_name("alert_privileges.sql").read_text())
        control.execute("""
            GRANT CONNECT ON DATABASE platform_control TO alert_callback;
            GRANT USAGE ON SCHEMA control TO alert_callback;
            GRANT EXECUTE ON FUNCTION control.record_airflow_callback(text,text,text,integer,integer,text,timestamptz) TO alert_callback;
        """)
        warehouse.execute("""
            GRANT CONNECT ON DATABASE warehouse TO publisher, delivery_reader;
            GRANT USAGE ON SCHEMA delivery TO delivery_reader;
            GRANT SELECT ON delivery.obligation,delivery.settlements TO delivery_reader;
            GRANT USAGE ON SCHEMA ops,silver_store TO publisher;
            GRANT SELECT,INSERT ON ops.publication_ledger,silver_store.projection TO publisher;
            GRANT USAGE ON SCHEMA gold_store TO publisher;
            GRANT SELECT,INSERT ON gold_store.fct_settlements,gold_store.projection,ops.delivery_obligation TO publisher;
            GRANT SELECT ON ops.delivery_target TO publisher;
            GRANT SELECT,INSERT,UPDATE ON ops.active_release,ops.gold_release TO publisher;
            GRANT EXECUTE ON FUNCTION ops.ensure_gold_partition(uuid) TO publisher;
        """)
        grant_semantic(warehouse)
        registry = provision(
            control,
            warehouse,
            UUID(os.environ["EDEP_PROJECT_ID"]),
            Path("/run/secrets/crypto"),
            new_storage_check=lambda: empty_project(root),
        )
        Path("/state/field_registry").write_text(
            json.dumps(
                {
                    version: value.hex()
                    for (alias, version), value in registry.approved.items()
                    if alias == "settlements_field"
                }
            )
        )
    for name, role, paths in [
        (
            "OBJECT_STORAGE",
            "ingest",
            [
                *("bronze/" + p for p in (*BATCH_ROOTS.values(), *HISTORY_ROOTS.values())),
                "bronze/replay",
                "artifacts/delivery",
            ],
        ),
        (
            "ml_storage",
            "ml",
            [
                "ml-artifacts/datasets",
                "ml-artifacts/credit_risk_scoring",
                "ml-artifacts/transaction_fraud_detection",
                "ml-artifacts/merchant_risk_scoring",
            ],
        ),
        (
            "profile_reader",
            "profile_reader",
            [
                "lakehouse/silver/settlements",
                "lakehouse/silver/payments",
                "lakehouse/silver/authorizations",
                "lakehouse/silver/terminals",
            ],
        ),
        ("operations_storage", "operations", ["artifacts/operations"]),
        ("lab_reader", "lab_reader", ["format-lab/runs", "lakehouse/lab"]),
        ("lab_storage", "lab", ["format-lab/runs", "format-lab/replay"]),
        ("stream_storage", "stream", ["bronze/stream"]),
        (
            "spark_storage",
            "spark",
            ["lakehouse/silver", "lakehouse/gold", "lakehouse/lab", "lakehouse/gold_ml"],
        ),
    ]:
        Path("/state/" + name).write_text(json.dumps(session(admin, role, paths)))
    Path("/state/retention_storage").write_text(
        json.dumps(session(admin, "operations", ["artifacts/operations/mesh"], orphan_cleanup=True))
    )
    flink = session(admin, "flink", ["artifacts/checkpoints/flink", "artifacts/savepoints/flink"])
    for key, value in {
        "flink_access": flink["login"],
        "flink_secret": flink["password"],
        "flink_token": flink["extra"]["session_token"],
    }.items():
        path = Path("/state") / key
        path.chmod(0o600)
        path.write_text(value)
        path.chmod(0o444)
    with mongo("admin") as client:
        mongo_access = events.configure(
            client, {name: secret("mongo_" + name) for name in ("seed", "cdc", "poll", "catalog")}
        )
        print("mongo_access=" + json.dumps(mongo_access, sort_keys=True))
    cluster = events.topics(kafka("admin"))
    if cluster != os.environ["KRAFT_CLUSTER_ID"]:
        raise ValueError("Cluster KRaft incorrecto")
    print("Bases, custodia, almacenamiento, réplica y topics verificados")


if __name__ == "__main__":
    main()
