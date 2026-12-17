"""Readiness del conjunto de scrapes del laboratorio."""

import time
from collections import Counter

import requests

TARGETS = {
    ("source-api", "source-api:8000"),
    ("prometheus", "localhost:9090"),
    ("otel", "otel-collector:9464"),
    ("cadvisor", "cadvisor:8080"),
    ("flink", "flink-jobmanager:9249"),
    ("flink", "flink-taskmanager:9249"),
}
BASE = "http://prometheus:9090/api/v1/"


def reason(message):
    message = message.lower()
    for hint, code in (
        ("401", "UNAUTHORIZED"),
        ("403", "FORBIDDEN"),
        ("timeout", "TIMEOUT"),
        ("deadline exceeded", "TIMEOUT"),
        ("connection refused", "CONNECTION_REFUSED"),
        ("no such host", "DNS"),
    ):
        if hint in message:
            return code
    return "SCRAPE_FAILED" if message else "NO_SAMPLE"


def wait(get, timeout=95):
    deadline = time.monotonic() + timeout
    expected = Counter(TARGETS)
    observations = {}
    while True:
        try:
            rows = get(BASE + "targets")["data"]["activeTargets"]
            current = Counter((row["labels"]["job"], row["labels"]["instance"]) for row in rows)
            observations = {
                key: (
                    "UP"
                    if row["health"] == "up" and not row["lastError"]
                    else reason(row["lastError"])
                )
                for row in rows
                if (key := (row["labels"]["job"], row["labels"]["instance"])) in TARGETS
            }
            if current == expected and all(code == "UP" for code in observations.values()):
                return {instance: observations[job, instance] for job, instance in sorted(TARGETS)}
        except requests.RequestException:
            observations = {}
            current = Counter()
        if time.monotonic() >= deadline:
            for key in sorted(TARGETS):
                code = "DUPLICATE" if current[key] > 1 else observations.get(key, "MISSING")
                print(f"prometheus-target {key[1]} {code}", flush=True)
            if current.keys() - TARGETS:
                print("prometheus-target unexpected UNEXPECTED", flush=True)
            raise TimeoutError("Objetivos de Prometheus sin scrape válido")
        time.sleep(min(5, max(0, deadline - time.monotonic())))
