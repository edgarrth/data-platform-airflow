from subprocess import CalledProcessError
from unittest.mock import patch

import pytest

from scripts.host_env import java_version
from scripts.host_network import JOBS, restrict, rules
from scripts.host_runtime import AIRFLOW_POLICY, verify_airflow_policy
from scripts.isolated_compose import infra_ready
from scripts.model_monitoring import summarize

NODES = {
    "prometheus": ["172.17.0.2"],
    "spark-master": ["172.18.0.2"],
    "spark-worker-1": ["172.18.0.3"],
    "spark-worker-2": ["172.18.0.4"],
}
TABLE = "edep_" + "f" * 32


def test_limits_to_three_ports_and_explicit_sources():
    text = rules(TABLE, NODES)
    assert "flush" not in text and "policy accept" in text
    assert "ip saddr { 172.17.0.2 } tcp dport 8000 accept" in text
    assert (
        "ip saddr { 172.18.0.2, 172.18.0.3, 172.18.0.4 } tcp dport { 39001, 39002 } accept" in text
    )
    assert "tcp dport { 8000, 39001, 39002 } counter drop" in text


@pytest.mark.parametrize("ip", ["", "127.0.0.1", "8.8.8.8", "172.18.0.2/16", "0.0.0.0/0"])
def test_reject_wide_or_invalid_origins(ip):
    with pytest.raises(ValueError):
        rules(TABLE, {**NODES, "prometheus": [ip]})


def test_cleanup_after_failed_verification(monkeypatch):
    monkeypatch.setattr("scripts.host_network.listeners", lambda: set())
    with (
        patch("scripts.host_network.subprocess.run") as run,
        patch(
            "scripts.host_network.subprocess.check_output", side_effect=CalledProcessError(1, "nft")
        ),
        pytest.raises(CalledProcessError),
        restrict(NODES),
    ):
        pytest.fail("No se debe iniciar el servidor")
    args = run.call_args.args[0]
    assert args[-4:-1] == ["delete", "table", "inet"]
    assert args[-1] in run.call_args_list[1].kwargs["input"]


def test_wait_for_initializers_and_healthy_services():
    rows = [dict(Service=key, State="exited", ExitCode=0) for key in JOBS]
    services = JOBS | {"postgres-platform"}
    assert not infra_ready(rows, services)
    rows.append(dict(Service="postgres-platform", State="running", Health="starting"))
    assert not infra_ready(rows, services)
    rows[-1]["Health"] = "healthy"
    assert infra_ready(rows, services)
    rows[0]["ExitCode"] = 1
    assert not infra_ready(rows, services)


def test_host_requires_installed_airflow_policy():
    with patch("scripts.host_runtime.subprocess.check_output", return_value="") as run:
        with pytest.raises(RuntimeError, match="make host-env"):
            verify_airflow_policy()
        assert run.call_args.args[0][1:3] == ["-I", "-c"]
        run.return_value = AIRFLOW_POLICY + "\n"
        verify_airflow_policy()


def test_host_requires_the_configured_jdk17(tmp_path, monkeypatch):
    monkeypatch.setenv("JAVA_HOME", str(tmp_path))
    with patch(
        "scripts.host_env.subprocess.check_output", return_value='openjdk version "25.0.5"'
    ) as run:
        with pytest.raises(ValueError, match="JDK 17"):
            java_version()
        assert run.call_args.args[0] == [tmp_path / "bin/java", "-version"]
        run.return_value = 'openjdk version "17.0.16"'
        assert java_version() == 'openjdk version "17.0.16"'


def test_performance_is_not_drift():
    rows = [
        dict(model="credit", process=process, state=state)
        for process, state in [("M09", "HEALTHY"), ("M08", "INSUFFICIENT_DATA"), ("M08", "HEALTHY")]
    ]
    assert len(summarize(rows)) == 3


def test_cleanup_has_timeout_and_retries_down():
    from subprocess import TimeoutExpired
    from unittest.mock import Mock

    from scripts.isolated_compose import cleanup_trial

    stack = Mock()
    stack.poll.return_value = None
    stack.wait.side_effect = [TimeoutExpired("up", 100), 0]
    invoke = Mock(side_effect=[CalledProcessError(1, "down"), "", "", "", ""])
    project = "edep-test-" + "a" * 16
    cleanup_trial(stack, ["docker", "compose", "-p", project], project, invoke)
    stack.terminate.assert_called_once()
    stack.kill.assert_called_once()
    assert invoke.call_count == 5
    assert all(project in c.args[0] for c in invoke.call_args_list[:2])
    assert all(
        "label=com.docker.compose.project=" + project in c.args[0]
        for c in invoke.call_args_list[2:]
    )


def test_never_cleanup_development():
    from unittest.mock import Mock

    from scripts.isolated_compose import cleanup_trial

    invoke = Mock()
    with pytest.raises(ValueError):
        cleanup_trial(Mock(), ["docker", "compose", "-p", "edep"], "edep", invoke)
    invoke.assert_not_called()


def test_firewall_retained_when_still_listening(monkeypatch):
    from scripts.host_network import remove_table

    monkeypatch.setattr("scripts.host_network.time.sleep", lambda delay: None)
    monkeypatch.setattr("scripts.host_network.listeners", lambda: {39001})
    with patch("scripts.host_network.subprocess.run") as run, pytest.raises(RuntimeError):
        remove_table(TABLE)
    run.assert_not_called()


@pytest.mark.parametrize("sig", ["SIGINT", "SIGHUP", "SIGTERM"])
def test_signal_cleanup_guard(sig):
    import signal

    from scripts.isolated_compose import trial_signals

    failure = getattr(signal, sig)
    before = signal.getsignal(failure)
    with pytest.raises(SystemExit), trial_signals():
        try:
            signal.raise_signal(failure)
        finally:
            assert signal.getsignal(failure) == signal.SIG_IGN
    assert signal.getsignal(failure) == before


def test_read_fragmented_child_identity():
    from scripts.host_process import read_info

    with (
        patch("scripts.host_process.select.select", return_value=([5], [], [])),
        patch("scripts.host_process.os.read", side_effect=[b'{"child-', b'pid":101}', b""]),
    ):
        assert read_info(5) == {"child-pid": 101}


def test_preserve_filter_when_recovery_fails(tmp_path):
    from unittest.mock import Mock

    from scripts.isolated_compose import stop_supervisor

    dest = tmp_path / "evidence"
    dest.mkdir()
    marker = tmp_path / "artifacts/host/filter"
    marker.parent.mkdir(parents=True)
    marker.write_text(TABLE)
    with (
        patch("scripts.isolated_compose.recover", side_effect=RuntimeError),
        pytest.raises(RuntimeError),
    ):
        stop_supervisor(Mock(), tmp_path, dest)
    assert (dest / "filter").read_text() == TABLE


def test_competing_start_cannot_recover_active_table(monkeypatch, tmp_path):
    from types import SimpleNamespace

    from scripts import host_runtime as runtime

    monkeypatch.setattr(runtime, "STATE", tmp_path)
    path = tmp_path / "supervisor.lock"
    with (
        path.open("a") as first,
        path.open("a") as second,
        patch.object(runtime, "recover") as recover,
    ):
        assert runtime.exclusive(first)
        with pytest.raises(RuntimeError, match="supervisor"):
            runtime.supervise(second, SimpleNamespace(stop=False))
        recover.assert_not_called()


def test_stop_recovers_truncated_owner_only_under_lock(monkeypatch, tmp_path):
    from types import SimpleNamespace

    from scripts import host_runtime as runtime

    monkeypatch.setattr(runtime, "STATE", tmp_path)
    monkeypatch.setattr(runtime, "listeners", lambda: set())
    pid = tmp_path / "supervisor.pid"
    pid.write_text('{"pid":')
    with (tmp_path / "supervisor.lock").open("a") as lock:
        runtime.supervise(lock, SimpleNamespace(stop=True))
    assert not pid.exists()


def test_stop_requires_actual_cleanup(monkeypatch, tmp_path):
    from types import SimpleNamespace

    from scripts import host_runtime as runtime

    monkeypatch.setattr(runtime, "STATE", tmp_path)
    monkeypatch.setattr(runtime, "listeners", lambda: {8000})
    with (
        (tmp_path / "supervisor.lock").open("a") as lock,
        pytest.raises(RuntimeError, match="limpieza"),
    ):
        runtime.supervise(lock, SimpleNamespace(stop=True))


def test_isolated_child_registration_uses_uninterruptible_cleanup(monkeypatch, tmp_path):
    from subprocess import TimeoutExpired
    from unittest.mock import Mock

    from scripts.isolated_compose import stop_supervisor

    supervisor = Mock()
    supervisor.poll.return_value = None
    supervisor.wait.side_effect = [TimeoutExpired("supervisor", 180), -9]
    with pytest.raises(RuntimeError, match="limpieza"):
        stop_supervisor(supervisor, tmp_path, tmp_path)
    supervisor.terminate.assert_called_once()
    supervisor.kill.assert_called_once()
    assert supervisor.wait.call_count == 2


def test_filter_reader_uses_one_session_and_reads_every_request(monkeypatch):
    import json

    from scripts import host_network as network

    monkeypatch.setattr(network, "nft", lambda: ["wsl.exe", "--exec", "/usr/sbin/nft"])
    # Máquina sin WSL. Se simula sólo el proceso hijo y se ejercitan las tuberías reales.
    popen = network.subprocess.Popen
    launched = []

    def launch(args, **kwargs):
        launched.append(args)
        assert args[-1] == TABLE
        data = {
            "nftables": [
                {"chain": {"hook": "input", "prio": -20, "policy": "accept"}},
                *[{"rule": {"expr": [{"accept": None}]}} for _ in range(3)],
                {"rule": {"expr": [{"counter": {"bytes": 4}}, {"drop": None}]}},
            ]
        }
        bash = network._READER.replace(
            '/usr/sbin/nft -j list table inet "$1"', "printf '%s' '" + json.dumps(data) + "'"
        )
        return popen(["bash", "-p", "-c", bash], **kwargs)

    monkeypatch.setattr(network.subprocess, "Popen", launch)
    with network.monitor(TABLE) as read:
        one = read()
        assert one[-1]["expr"][0]["counter"] is None
        assert read() == one
    assert len(launched) == 1


def test_filter_reader_fails_closed():
    import io
    import os
    from types import SimpleNamespace

    from scripts.host_network import monitor, read_rules

    with pytest.raises(ValueError), monitor("otra_tabla"):
        pytest.fail()
    reader, writer = os.pipe()
    with os.fdopen(reader, "rb") as output, os.fdopen(writer, "wb") as response:
        process = SimpleNamespace(stdin=io.BytesIO(), stdout=output, poll=lambda: None)
        with pytest.raises(TimeoutError, match="Sin respuesta"):
            read_rules(process, timeout=0.01)
        response.close()
        with pytest.raises(RuntimeError, match="Lectura incompleta"):
            read_rules(process, timeout=2)


def test_native_filter_reads_fresh_snapshot(monkeypatch):
    from scripts import host_network as network

    monkeypatch.setattr(network, "nft", lambda: ["/usr/sbin/nft"])
    with (
        patch("scripts.host_network.snapshot", side_effect=[1, 2]) as lookup,
        network.monitor(TABLE) as read,
    ):
        assert (read(), read()) == (1, 2)
        lookup.assert_called_with(TABLE)
