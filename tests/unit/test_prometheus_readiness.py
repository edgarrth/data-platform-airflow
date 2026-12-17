from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from infrastructure.init import prometheus


def up_targets():
    return [
        dict(labels=dict(job=job, instance=instance), health="up", lastError="")
        for job, instance in sorted(prometheus.TARGETS)
    ]


def test_readiness_checks_the_deployed_scrape_inventory():
    path = Path(__file__).resolve().parents[2] / "infrastructure/config/prometheus/prometheus.yaml"
    config = yaml.safe_load(path.read_text())
    assert {
        (job["job_name"], target)
        for job in config["scrape_configs"]
        for group in job["static_configs"]
        for target in group["targets"]
    } == prometheus.TARGETS


def test_readiness_waits_for_the_complete_scrape_set(monkeypatch):
    expected = up_targets()
    replies = iter([expected[:-1], expected])
    sleeps = []
    monkeypatch.setattr(
        prometheus, "time", SimpleNamespace(monotonic=lambda: 0, sleep=sleeps.append)
    )

    def get(url):
        assert url.endswith("/api/v1/targets")
        return {"data": {"activeTargets": next(replies)}}

    assert prometheus.wait(get) == {target["labels"]["instance"]: "UP" for target in expected}
    assert sleeps == [5]


def test_readiness_logs_only_sanitized_scrape_failures(capsys):
    rows = up_targets()
    source = next(row for row in rows if row["labels"]["job"] == "source-api")
    source.update(health="down", lastError="source password fixture: context deadline exceeded")
    rows.append(rows[0])
    rows.append(dict(labels=dict(job="unrecognized", instance="private-identifier:443")))
    with pytest.raises(TimeoutError, match="Prometheus"):
        prometheus.wait(lambda _: {"data": {"activeTargets": rows}}, timeout=0)
    lines = capsys.readouterr().out.splitlines()
    assert "prometheus-target source-api:8000 TIMEOUT" in lines
    assert "prometheus-target cadvisor:8080 DUPLICATE" in lines
    assert "prometheus-target unexpected UNEXPECTED" in lines
    assert not any("fixture" in line or "private-identifier" in line for line in lines)
