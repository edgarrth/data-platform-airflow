import httpx
import pytest

from infrastructure.init.prometheus import TARGETS
from scripts.runtime_mode import probe


@pytest.mark.parametrize(
    "fault,expected",
    [(None, "PASS"), ("triggerer", "AIRFLOW_TRIGGERER"), ("target", "PROMETHEUS_TARGETS")],
)
def test_runtime_probe_checks_services_and_the_configured_scrapes(fault, expected):
    health = {
        key: dict(status="unhealthy" if key == fault else "healthy")
        for key in ("metadatabase", "scheduler", "dag_processor", "triggerer")
    }
    jobs = [
        dict(name=key + "-g1", state="RUNNING")
        for key in ("payment_correlation_live", "fraud_risk_live")
    ]
    targets = [
        dict(labels=dict(job=job, instance=instance), health="up", lastError="")
        for job, instance in sorted(TARGETS)
    ]
    if fault == "target":
        targets[-1] = targets[0]

    def respond(request):
        return httpx.Response(
            200,
            json={
                "/api/v2/monitor/health": health,
                "/jobs/overview": {"jobs": jobs},
                "/api/v1/targets": {"data": {"activeTargets": targets}},
            }[request.url.path],
        )

    with httpx.Client(transport=httpx.MockTransport(respond)) as api:
        assert probe(api) == expected
