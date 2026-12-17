"""Entrega local y redrive con roles y restricciones PostgreSQL."""

import json
import socket
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from uuid import UUID, uuid4

import httpx
import psycopg
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pe.axiz.pipelines.jobs.python.operations import (
    alert_outbox,
    financial_expectations,
    mesh,
    policy,
)
from pe.axiz.simulators.api.ops_alerts import router
from psycopg import sql
from psycopg.errors import InsufficientPrivilege, RaiseException
from psycopg.types.json import Jsonb

from infrastructure.init.migrate import migrate
from scripts.evidence import ROOT
from scripts.g0_custody import laboratory
from scripts.operations_status import alert_status
from scripts.reporting_checks import VIEWS


def prepare(db, password):
    db.execute("""
        CREATE ROLE grafana_reader NOLOGIN;
    """)
    for name in ("alert_dispatcher", "alert_receiver", "fixture_operator"):
        verifier = db.pgconn.encrypt_password(password.encode(), name.encode(), b"scram-sha-256")
        db.execute(
            sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
                sql.Identifier(name), sql.Literal(verifier.decode())
            )
        )
    db.execute("GRANT alert_operator TO fixture_operator")
    migrate(db)
    db.execute((ROOT / "infrastructure/init/alert_privileges.sql").read_text())
    db.execute((ROOT / "infrastructure/init/grafana_readonly.sql").read_text())
    db.execute("""
        GRANT USAGE ON SCHEMA control TO ingest;
        GRANT SELECT,INSERT,UPDATE ON control.mesh_run TO ingest;
        GRANT SELECT,INSERT,UPDATE(resolved_at,acknowledged_at) ON control.alert_event TO ingest;
        GRANT SELECT,INSERT ON control.operation_report TO ingest;
        GRANT SELECT ON control.silver_plan,control.silver_commit,control.financial_reconciliation TO ingest;
        GRANT CONNECT ON DATABASE platform_control TO fixture_operator;
    """)


def publish(db, admin, monkeypatch, suffix, raw_policy=None, audit=None):
    run = f"fixture_{suffix}"
    dag = "financial_gold_build"
    url = f"http://127.0.0.1:8080/dags/{dag}/runs/{run}"
    settings, state = policy.load(db, raw_policy, f"policy_{suffix}", ROOT / "pipelines/config")
    inventory = {
        name: dict(meshes=["mesh_gold" if name == dag else "mesh_operations"], history=[])
        for name in settings.effective
    }
    record = dict(
        dag_run_id=run,
        run_type="manual",
        run_after=None,
        start_date=None,
        end_date=None,
        state="failed",
        url=url,
    )
    if audit is not None:
        record["airflow_audit"] = audit
    inventory[dag]["history"].append(record)
    monkeypatch.setattr(mesh, "collect", lambda pending=(): inventory)
    mesh.observe(db, f"reconcile_{suffix}_1", settings, state)
    mesh.observe(db, f"reconcile_{suffix}_2", settings, state)
    ((event, sha),) = admin.execute(
        """SELECT o.alert_id,o.payload_sha256 FROM control.alert_outbox o
           JOIN control.alert_event e ON e.event_id=o.alert_id WHERE e.run_id=%s""",
        (run,),
    ).fetchall()
    return event, dict(alert_id=str(event), payload_sha256=sha.hex())


def status(db, event):
    return db.execute(
        "SELECT state,attempts,last_error FROM control.alert_outbox WHERE alert_id=%s", (event,)
    ).fetchone()


def test_deadline_uses_the_queue_clock_across_the_transition_to_running():
    queued = datetime(2026, 12, 17, 1, tzinfo=UTC)
    run = {"state": "queued", "queued_at": queued.isoformat(), "start_date": None}
    assert mesh.late_since(run, queued + timedelta(minutes=9), 10) is None
    assert mesh.late_since(run, queued + timedelta(minutes=10), 10) == queued
    run |= {"state": "running", "start_date": (queued + timedelta(minutes=8)).isoformat()}
    assert mesh.late_since(run, queued + timedelta(minutes=11), 10) == queued
    assert mesh.late_since(run | {"state": "success"}, queued + timedelta(minutes=11), 10) is None


def test_financial_expectation_alerts_without_fabricating_an_airflow_run():
    dag = financial_expectations.DAG
    now = datetime.now(UTC)
    emitted = now - timedelta(hours=1)
    payments, settlements = uuid4(), uuid4()
    with (
        laboratory() as lab,
        lab.connection("platform_control", admin=True) as admin,
        lab.connection("platform_control", admin=True) as worker,
    ):
        prepare(admin, uuid4().hex)
        worker.execute("SET ROLE ingest")
        settings, _ = policy.load(
            worker, None, "test_financial_deadline", ROOT / "pipelines/config"
        )
        metadata = dict(
            paused=False,
            issues=[],
            history=[],
            meshes=["mesh_gold"],
            url=f"http://airflow/dags/{dag}",
        )
        admin.execute(
            """INSERT INTO control.silver_plan(plan_id,dataset,inputs,input_hash)
               VALUES(%s,'payments','{}',decode(repeat('01',32),'hex'))""",
            (payments,),
        )
        admin.execute(
            """INSERT INTO control.silver_commit(plan_id,snapshots,counts,checksum,emitted_at)
               VALUES(%s,'{"payments": "snapshot-a"}','{}',decode(repeat('02',32),'hex'),%s)""",
            (payments, emitted),
        )
        with worker.transaction():
            assert (
                financial_expectations.reconcile(worker, settings, metadata | {"paused": True}, now)
                is None
            )
            observed = financial_expectations.reconcile(worker, settings, metadata, now)
        assert observed["status"] == "WAITING_INPUT"
        assert observed["alert_id"]
        with worker.transaction():
            observed = financial_expectations.reconcile(worker, settings, metadata, now)
        assert observed["alert_id"] is None
        (alert,) = admin.execute(
            "SELECT reason,run_id,resolved_at,expected_at FROM ops_reporting.alerts WHERE dag_id=%s",
            (dag,),
        ).fetchall()
        assert alert == ("INPUT_OVERDUE", None, None, emitted + timedelta(minutes=30))
        admin.execute(
            """INSERT INTO control.silver_plan(plan_id,dataset,inputs,input_hash)
               VALUES(%s,'settlements',%s,decode(repeat('03',32),'hex'))""",
            (settlements, Jsonb({"snapshots": {"payments": "snapshot-a"}})),
        )
        admin.execute(
            """INSERT INTO control.silver_commit(plan_id,snapshots,counts,checksum,emitted_at)
               VALUES(%s,'{}','{}',decode(repeat('04',32),'hex'),%s)""",
            (settlements, emitted),
        )
        with worker.transaction():
            observed = financial_expectations.reconcile(worker, settings, metadata, now)
        assert observed["status"] == "LATE"
        assert observed["alert_id"]
        cut = {"payments": str(payments), "settlements": str(settlements)}
        real_history = metadata | {"history": [{"financial_cut": cut, "state": "running"}]}
        with worker.transaction():
            assert (
                financial_expectations.reconcile(worker, settings, real_history, now)["status"]
                == "RUNNING"
            )
        assert admin.execute(
            """SELECT reason,run_id,resolved_at,payload->>'event_type'
               FROM control.alert_event e JOIN control.alert_outbox o ON o.alert_id=e.event_id
               WHERE dag_id=%s ORDER BY reason""",
            (dag,),
        ).fetchall() == [
            ("EXPECTED_RUN_MISSING", None, now, "EXPECTED_RUN_MISSING"),
            ("INPUT_OVERDUE", None, now, "INPUT_OVERDUE"),
        ]
        assert admin.execute("SELECT count(*) FROM control.mesh_run").fetchone() == (0,)


def unavailable(request):
    raise httpx.ConnectError("receptor de prueba sin servicio", request=request)


def test_receiver_wire_unavailable_and_lost_ack_survive_dispatcher_restart(tmp_path, monkeypatch):
    bearer = uuid4().hex + uuid4().hex
    secret = tmp_path / "alert_token"
    secret.write_text(bearer)
    secret.chmod(0o600)
    with (
        laboratory() as lab,
        lab.connection("platform_control", admin=True) as admin,
        lab.connection("platform_control", admin=True) as producer,
    ):
        password = uuid4().hex
        prepare(admin, password)
        producer.execute("SET ROLE ingest")

        def connect(role):
            options = admin.info.get_parameters() | dict(user=role, password=password)
            return psycopg.connect(**options, autocommit=True)

        app = FastAPI()
        app.include_router(router(lambda: connect("alert_receiver"), secret))
        event, message = publish(producer, admin, monkeypatch, "wire")
        receipts = []

        class DropAck(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                response = receiver.post(self.path, content=body, headers=dict(self.headers))
                receipts.append((response.status_code, response.json()))
                self.close_connection = True
                self.connection.shutdown(socket.SHUT_RDWR)

        with (
            TestClient(app) as receiver,
            ThreadingHTTPServer(("127.0.0.1", 0), DropAck, bind_and_activate=False) as server,
            httpx.Client(
                headers={"Authorization": "Bearer " + bearer}, timeout=3, trust_env=False
            ) as api,
        ):
            server.server_bind()
            monkeypatch.setattr(
                alert_outbox, "RECEIVER", f"http://127.0.0.1:{server.server_port}/lab/ops/alerts"
            )
            with connect("alert_dispatcher") as dispatcher:
                assert alert_outbox.deliver(dispatcher, api)["failed_attempts"] == 1
                assert status(admin, event) == ("RETRY", 1, "RECEIVER_UNAVAILABLE")
                assert alert_outbox.deliver(dispatcher, api)["claimed"] == 0
            due(admin, event)
            server.server_activate()
            server_thread = Thread(target=server.serve_forever, daemon=True)
            server_thread.start()
            try:
                with connect("alert_dispatcher") as dispatcher:
                    (reserved,) = alert_outbox.claim(dispatcher)
                    assert reserved[0] == event
                    assert alert_outbox.send(api, *reserved) == "RECEIVER_UNAVAILABLE"
                assert len(receipts) == 1 and receipts[0][0] == 200
                assert all(receipts[0][1][k] == v for k, v in message.items())
                assert status(admin, event) == ("SENDING", 2, "RECEIVER_UNAVAILABLE")
                with connect("alert_dispatcher") as restarted:
                    outcome = alert_outbox.deliver(restarted, api)
                assert outcome == dict(claimed=0, confirmed=1, failed_attempts=0)
                assert status(admin, event) == ("DELIVERED", 2, None)
            finally:
                server.shutdown()
                server_thread.join(5)


def due(db, event):
    db.execute(
        "UPDATE control.alert_outbox SET next_retry_at=clock_timestamp() WHERE alert_id=%s",
        (event,),
    )


def expire(db, event):
    db.execute(
        "UPDATE control.alert_outbox SET lease_until=clock_timestamp() WHERE alert_id=%s", (event,)
    )


def test_callback_reconciles_task_policy_and_recovery(monkeypatch):
    dag, run, task = "financial_gold_build", "callback_task_test", "stage.check"
    url = f"http://127.0.0.1:8080/dags/{dag}/runs/{run}"
    with (
        laboratory() as lab,
        lab.connection("platform_control", admin=True) as admin,
        lab.connection("platform_control", admin=True) as producer,
        lab.connection("platform_control", admin=True) as callback,
    ):
        prepare(admin, uuid4().hex)
        admin.execute("""
            CREATE ROLE alert_callback NOLOGIN;
            GRANT USAGE ON SCHEMA control TO alert_callback;
            GRANT EXECUTE ON FUNCTION control.record_airflow_callback(text,text,text,integer,integer,text,timestamptz) TO alert_callback
        """)
        callback.execute("SET ROLE alert_callback")
        candidate, _ = policy.load(producer, None, run, ROOT / "pipelines/config")
        raw = candidate.document | {
            "version": 2,
            "rules": candidate.document["rules"]
            + [
                dict(
                    dag_id=dag,
                    task_id=task,
                    events=["TASK_FAILED", "TASK_RETRY"],
                    severity="WARN",
                    notify_on_retry_after=2,
                )
            ],
        }
        validated_tasks = []
        monkeypatch.setattr(
            policy.Policy, "check_tasks", lambda value: validated_tasks.extend(value.task_rules)
        )
        settings, state = policy.load(
            producer, json.dumps(raw), "updated", ROOT / "pipelines/config"
        )
        assert validated_tasks == [(dag, task)]
        assert state == "VALID" and settings.effective[dag]["severity"] == "CRITICAL"
        assert settings.task_settings(dag, task)["severity"] == "WARN"

        def emit(event, attempt, mapped=4):
            callback.execute(
                "SELECT control.record_airflow_callback(%s,%s,%s,%s,%s,%s)",
                (dag, run, task, mapped, attempt, event),
            )

        for event, attempt in (
            ("TASK_SUCCEEDED", 1),
            ("TASK_RETRY", 1),
            ("TASK_RETRY", 2),
            ("TASK_FAILED", 3),
            ("TASK_FAILED", 3),
            ("TASK_FAILED", 5),
            ("TASK_FAILED", 6),
        ):
            emit(event, attempt)
        with pytest.raises(InsufficientPrivilege):
            callback.execute("SELECT * FROM control.airflow_callback")
        with pytest.raises(InsufficientPrivilege):
            callback.execute("UPDATE control.alert_outbox SET last_error='unauthorized'")
        producer.execute("SET ROLE ingest")
        inventory = {name: dict(meshes=["mesh_gold"], history=[]) for name in settings.effective}
        inventory[dag]["history"] = [
            dict(
                dag_run_id=run,
                run_type="manual",
                run_after=None,
                start_date=None,
                end_date=None,
                state="running",
                url=url,
            )
        ]
        observed = inventory[dag]["history"][0]
        timestamp = datetime.now(UTC)
        observed["task_attempts"] = [
            dict(
                task_id=task,
                map_index=4,
                try_number=attempt,
                state="failed",
                end_date=timestamp.isoformat(),
            )
            for attempt in (1, 2)
        ]
        observed["tasks"] = [
            dict(
                task_id=task,
                map_index=4,
                try_number=3,
                state="failed",
                end_date=timestamp.isoformat(),
            )
        ]
        observed["task_audit_complete"] = True
        observed["task_attempts"].append(
            dict(
                task_id=task,
                map_index=4,
                try_number=5,
                state="success",
                end_date=timestamp.isoformat(),
            )
        )
        admin.execute(
            "UPDATE control.airflow_callback SET occurred_at=clock_timestamp()-interval '3 minutes' WHERE try_number=5"
        )
        admin.execute(
            "UPDATE control.airflow_callback SET occurred_at=clock_timestamp()-interval '3 minutes' WHERE try_number=6"
        )
        monkeypatch.setattr(mesh, "collect", lambda pending=(): inventory)
        mesh.observe(producer, "callbacks1", settings, state)
        mesh.observe(producer, "callbacks2", settings, state)
        assert admin.execute("""
            SELECT d.reason,d.task_id,d.map_index,d.try_number,d.severity,d.source,e.resolved_at
            FROM ops_reporting.alert_delivery_summary d JOIN control.alert_event e ON d.event_id=e.event_id
            ORDER BY d.try_number
        """).fetchall() == [
            ("TASK_RETRY", task, 4, 2, "WARN", "AIRFLOW_CALLBACK", None),
            ("TASK_FAILED", task, 4, 3, "WARN", "AIRFLOW_CALLBACK", None),
        ]
        assert admin.execute(
            "SELECT reconciliation_result FROM control.airflow_callback WHERE try_number=5"
        ).fetchone() == ("MISMATCH",)
        assert admin.execute("""
            SELECT reconciliation_result,next_check_at>clock_timestamp()
            FROM control.airflow_callback WHERE try_number=6
        """).fetchone() == (None, True)
        emit("TASK_SUCCEEDED", 4)
        observed["tasks"] = [
            dict(
                task_id=task,
                map_index=4,
                try_number=4,
                state="success",
                end_date=datetime.now(UTC).isoformat(),
                airflow_audit={"event": "patch_task_instance", "event_log_id": 5},
            )
        ]
        mesh.observe(producer, "callbacks_manual", settings, state)
        assert admin.execute(
            "SELECT count(*) FROM control.alert_event WHERE resolved_at IS NOT NULL"
        ).fetchone() == (0,)
        observed["tasks"][0].pop("airflow_audit")
        admin.execute(
            "UPDATE control.airflow_callback SET next_check_at=clock_timestamp() WHERE try_number=4"
        )
        mesh.observe(producer, "callbacks3", settings, state)
        assert admin.execute(
            "SELECT count(*) FROM control.alert_event WHERE resolved_at IS NOT NULL"
        ).fetchone() == (2,)
        for mapped in (6, 7):
            observed["tasks"].append(
                dict(
                    task_id=task,
                    map_index=mapped,
                    try_number=1,
                    state="failed",
                    end_date=(datetime.now(UTC) - timedelta(seconds=31)).isoformat(),
                )
            )
        admin.execute("""
            UPDATE control.airflow_callback
            SET occurred_at=clock_timestamp()-interval '2 days',next_check_at=clock_timestamp()
            WHERE try_number=6
        """)
        summary = mesh.observe(producer, "callbacks_fallback", settings, state)
        assert summary["pending_callbacks"] == 0 and summary["unobservable_callbacks"] == 1
        assert admin.execute("""
            SELECT d.reason,d.severity,d.source FROM ops_reporting.alert_delivery_summary d
            WHERE d.map_index=6
        """).fetchone() == ("TASK_FAILED", "WARN", "AIRFLOW_API")
        emit("TASK_SUCCEEDED", 2, mapped=6)
        assert admin.execute(
            "SELECT count(*) FROM control.airflow_callback WHERE map_index=6 AND event_type='TASK_SUCCEEDED'"
        ).fetchone() == (1,)
        finish = datetime.now(UTC)
        for task_record in observed["tasks"][1:]:
            task_record.update(
                state="success",
                try_number=2,
                start_date=(finish - timedelta(seconds=1)).isoformat(),
                end_date=finish.isoformat(),
            )
        mesh.observe(producer, "callbacks_api_recovery", settings, state)
        assert admin.execute(
            "SELECT count(*) FROM control.alert_event WHERE resolved_at IS NOT NULL AND map_index IN (6,7)"
        ).fetchone() == (2,)


def test_local_ack_retry_and_authorized_redrive(tmp_path, monkeypatch):
    bearer = uuid4().hex + uuid4().hex
    secret = tmp_path / "alert_token"
    secret.write_text(bearer)
    secret.chmod(0o600)
    with (
        laboratory() as lab,
        lab.connection("platform_control", admin=True) as admin,
        lab.connection("platform_control", admin=True) as producer,
    ):
        password = uuid4().hex
        prepare(admin, password)
        producer.execute("SET ROLE ingest")

        def connect(role):
            params = admin.info.get_parameters()
            return psycopg.connect(**(params | dict(user=role, password=password)), autocommit=True)

        app = FastAPI()
        app.include_router(router(lambda: connect("alert_receiver"), secret))
        client = TestClient(app, headers={"Authorization": "Bearer " + bearer})
        first, message = publish(producer, admin, monkeypatch, "first")
        with connect("alert_receiver") as db:
            assert db.execute("SELECT session_user").fetchone() == ("alert_receiver",)
            with pytest.raises(InsufficientPrivilege):
                db.execute("SELECT payload FROM control.alert_outbox")
            with pytest.raises(InsufficientPrivilege):
                db.execute("UPDATE control.alert_delivery SET received_at=clock_timestamp()")
        url = "/lab/ops/alerts"
        assert status(admin, first) == ("PENDING", 0, None)
        unreserved = {"X-Alert-Reservation": str(uuid4())}
        assert client.post(url, json=message, headers=unreserved).status_code == 409
        assert (
            client.post(
                url, json=message, headers={"Authorization": "Bearer incorrecto"}
            ).status_code
            == 401
        )
        assert (
            client.post(url, json={}, headers={"Authorization": "Bearer incorrecto"}).status_code
            == 401
        )
        secret.unlink()
        assert client.get(f"{url}/{first}").status_code == 503
        secret.write_text(bearer)
        assert client.get(f"{url}/{first}").status_code == 404
        with (
            connect("alert_dispatcher") as dispatcher,
            httpx.Client(transport=httpx.MockTransport(unavailable)) as missing,
        ):
            assert alert_outbox.deliver(dispatcher, missing) == dict(
                claimed=1, confirmed=0, failed_attempts=1
            )
            assert status(admin, first) == ("RETRY", 1, "RECEIVER_UNAVAILABLE")
            assert alert_outbox.deliver(dispatcher, missing) == dict(
                claimed=0, confirmed=0, failed_attempts=0
            )
            assert status(admin, first)[1] == 1

        def lost_ack(request):
            assert json.loads(request.content) == message
            reserved = {"X-Alert-Reservation": request.headers["X-Alert-Reservation"]}
            with ThreadPoolExecutor(max_workers=2) as executor:
                replies = [
                    executor.submit(client.post, url, json=message, headers=reserved)
                    for _ in range(2)
                ]
                assert [reply.result(5).status_code for reply in replies] == [200, 200]
            raise httpx.ReadTimeout("acuse perdido", request=request)

        due(admin, first)
        with (
            connect("alert_dispatcher") as dispatcher,
            httpx.Client(transport=httpx.MockTransport(lost_ack)) as lost,
        ):
            assert alert_outbox.deliver(dispatcher, lost) == dict(
                claimed=1, confirmed=1, failed_attempts=0
            )
        assert status(admin, first) == ("DELIVERED", 2, None)
        received = alert_status(client, first)
        assert client.post(url, json=message, headers=unreserved).json() == received
        assert (
            client.post(
                url, json={**message, "payload_sha256": "a" * 64}, headers=unreserved
            ).status_code
            == 409
        )
        assert UUID(received["alert_id"]) == first

        second, _ = publish(producer, admin, monkeypatch, "second")
        with (
            connect("alert_dispatcher") as dispatcher,
            httpx.Client(transport=httpx.MockTransport(unavailable)) as missing,
        ):
            for wait in (30, 60, 120, 240, 480):
                due(admin, second)
                alert_outbox.deliver(dispatcher, missing)
                delay = admin.execute(
                    "SELECT extract(epoch FROM next_retry_at-clock_timestamp()) FROM control.alert_outbox WHERE alert_id=%s",
                    (second,),
                ).fetchone()[0]
                assert wait - 2 <= delay <= wait
        assert status(admin, second) == ("DEAD_LETTER", 5, "RECEIVER_UNAVAILABLE")

        action = "SELECT control.redrive_alert(%s,%s,%s,%s)"
        params = (second, uuid4(), 0, "Receptor del laboratorio restablecido")
        with pytest.raises(InsufficientPrivilege):
            producer.execute(action, params)
        for role in (producer, connect("alert_dispatcher")):
            with pytest.raises(InsufficientPrivilege):
                role.execute(
                    "UPDATE control.alert_outbox SET state='PENDING' WHERE alert_id=%s", (second,)
                )
            with pytest.raises(InsufficientPrivilege):
                role.execute(
                    "UPDATE control.alert_outbox SET state='DELIVERED',delivered_at=now() WHERE alert_id=%s",
                    (second,),
                )
            if role is not producer:
                role.close()
        with connect("fixture_operator") as operator:
            assert operator.execute(action, params).fetchone() == (1,)
            assert operator.execute(action, params).fetchone() == (1,)
            with pytest.raises(RaiseException, match="reutilizada"):
                operator.execute(action, (*params[:3], "Cambio de motivo incompatible"))
            with pytest.raises(RaiseException, match="fuera de la cola"):
                operator.execute(action, (second, uuid4(), *params[2:]))
        assert status(admin, second) == ("PENDING", 0, None)
        with connect("alert_dispatcher") as dispatcher:
            assert alert_outbox.deliver(dispatcher, client) == dict(
                claimed=1, confirmed=1, failed_attempts=0
            )
        assert admin.execute("SELECT count(*) FROM control.alert_delivery").fetchone() == (2,)
        assert admin.execute("SELECT actor,version FROM control.alert_redrive").fetchall() == [
            ("fixture_operator", 1)
        ]
        file = ROOT / "infrastructure/config/grafana/dashboards/edep-command-center.json"
        dashboard = json.loads(file.read_text())
        statement = next(
            target["rawSql"]
            for panel in dashboard["panels"]
            for target in panel.get("targets", [])
            if "alert_delivery_summary" in target.get("rawSql", "")
        ).replace(
            "$__timeFilter(a.created_at)", "a.created_at > clock_timestamp()-interval '1 day'"
        )
        with admin.transaction():
            admin.execute("SET LOCAL ROLE grafana_reader")
            rows = admin.execute(statement).fetchall()
            readable = admin.execute(
                """SELECT table_name FROM information_schema.views
                   WHERE table_schema='ops_reporting'"""
            ).fetchall()
        assert len(rows) == 2 and {row[4] for row in rows} == {"DELIVERED"}
        assert {name for (name,) in readable} == VIEWS

        third, posted = publish(producer, admin, monkeypatch, "third")
        with (
            connect("alert_dispatcher") as worker,
            connect("alert_dispatcher") as competing_worker,
            ThreadPoolExecutor(max_workers=1) as executor,
        ):
            with worker.transaction():
                ((event, _, token),) = alert_outbox.claim(worker)
                assert event == third
                assert executor.submit(alert_outbox.claim, competing_worker).result(3) == []
            for attempt in range(2, 6):
                expire(admin, third)
                ((event, _, rival),) = alert_outbox.claim(competing_worker)
                assert event == third and token != rival
                assert status(admin, third) == ("SENDING", attempt, None)
                assert alert_outbox.failure(worker, third, token, "RECEIVER_UNAVAILABLE") is False
                assert (
                    client.post(
                        url, json=posted, headers={"X-Alert-Reservation": str(token)}
                    ).status_code
                    == 409
                )
                token = rival
            expire(admin, third)
            assert alert_outbox.claim(competing_worker) == []
            assert status(admin, third) == ("DEAD_LETTER", 5, "DELIVERY_UNCONFIRMED")
            assert (
                client.post(
                    url, json=posted, headers={"X-Alert-Reservation": str(token)}
                ).status_code
                == 409
            )
            assert worker.execute("SELECT control.reconcile_alert_delivery()").fetchone() == (0,)

        fourth, _ = publish(producer, admin, monkeypatch, "fourth")
        with connect("alert_dispatcher") as dispatcher:
            for response, expected in (
                (httpx.Response(200, json={}), "INVALID_ACK"),
                (httpx.Response(503), "RECEIVER_HTTP_503"),
                (httpx.Response(409), "RECEIVER_HTTP_409"),
            ):
                due(admin, fourth)
                transport = httpx.MockTransport(lambda _, result=response: result)
                with httpx.Client(transport=transport) as faulty:
                    assert alert_outbox.deliver(dispatcher, faulty)["failed_attempts"] == 1
                assert status(admin, fourth)[2] == expected
        assert status(admin, fourth) == ("DEAD_LETTER", 3, "RECEIVER_HTTP_409")

        config = ROOT / "pipelines/config"
        baseline, _ = policy.load(producer, None, "policy_baseline", config)
        custom = baseline.document | {
            "version": 2,
            "rules": [
                *baseline.document["rules"],
                {"dag_id": "financial_gold_build", "severity": "WARN"},
            ],
        }
        fifth, _ = publish(producer, admin, monkeypatch, "custom", json.dumps(custom))
        sixth, _ = publish(producer, admin, monkeypatch, "fallback", "{invalida")
        effective = admin.execute(
            """SELECT alert_id,payload->>'severity',payload->>'policy_version',payload->>'policy_sha256'
               FROM control.alert_outbox WHERE alert_id IN (%s,%s)""",
            (fifth, sixth),
        ).fetchall()
        assert len(effective) == 2
        assert {(severity, version, digest) for _, severity, version, digest in effective} == {
            ("WARN", "2", effective[0][3])
        }
        assert effective[0][3] != baseline.sha256
        assert admin.execute(
            "SELECT results->>'policy_state' FROM control.operation_report WHERE process='O01' AND run_id='reconcile_fallback_1'"
        ).fetchone() == ("INVALID_CONFIGURATION",)

        manual, _ = publish(
            producer,
            admin,
            monkeypatch,
            "manual_action",
            audit={"event": "patch_dag_run", "event_log_id": 42, "when": "2026-12-15T03:28:54Z"},
        )
        row = admin.execute(
            "SELECT airflow_audit_event,airflow_audit_id FROM ops_reporting.alert_delivery_summary WHERE event_id=%s",
            (manual,),
        ).fetchone()
        assert row == ("patch_dag_run", "42")
        observed = mesh.collect()["financial_gold_build"]["history"][0]
        observed["state"] = "success"
        mesh.observe(producer, "manual_success", baseline, "VALID")
        assert admin.execute(
            "SELECT resolved_at IS NULL FROM control.alert_event WHERE event_id=%s", (manual,)
        ).fetchone() == (True,)
        observed.pop("airflow_audit")
        mesh.observe(producer, "observed_recovery", baseline, "VALID")
        assert admin.execute(
            "SELECT resolved_at IS NULL FROM control.alert_event WHERE event_id=%s", (manual,)
        ).fetchone() == (False,)
        observed.update(state="failed", start_date=datetime.now(UTC).isoformat())
        mesh.observe(producer, "failed_after_clear", baseline, "VALID")
        assert admin.execute(
            "SELECT count(*),count(*) FILTER (WHERE resolved_at IS NULL) FROM control.alert_event WHERE dag_id=%s AND run_id=%s",
            ("financial_gold_build", observed["dag_run_id"]),
        ).fetchone() == (2, 1)
