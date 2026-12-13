"""P12. Contrastación de la generación F01 con el estado vivo del JobManager."""

BASE = "http://flink-jobmanager:8081"
MAX_CHECKPOINT_AGE = 180


def checkpoint(key, generation, job_id, latest, now):
    """Acepta el formato original de G1 y el prefijo por generación de F01."""
    if not latest or type(latest.get("id")) is not int or latest["id"] < 1:
        return None
    prefix = "s3://artifacts/checkpoints/flink/"
    suffix = f"{job_id}/chk-{latest['id']}"
    paths = {f"{prefix}{key}/{generation}/{suffix}"}
    if generation == 1:
        paths.add(prefix + suffix)
    age = now - latest["trigger_timestamp"] / 1000
    path = latest.get("external_path")
    return path if path in paths and -5 <= age <= MAX_CHECKPOINT_AGE else None


def probe(expected, fetch, now):
    overview = fetch(BASE + "/overview")
    jobs = fetch(BASE + "/jobs/overview")["jobs"]
    live = [j for j in jobs if j["state"] not in {"FAILED", "CANCELED", "FINISHED"}]
    valid = (
        overview["taskmanagers"] > 0
        and overview["slots-total"] >= len(expected)
        and {e[0] for e in expected} == {"fraud_risk_live", "payment_correlation_live"}
    )
    details = {
        "slots": overview["slots-total"],
        "available": overview["slots-available"],
        "jobs": [],
    }
    for key, generation, job_id, state, model in expected:
        current = [j for j in live if j["name"].startswith(key + "-g")]
        detail = dict(job=key, generation=generation, job_id=job_id, release=model, healthy=False)
        details["jobs"].append(detail)
        if (
            state != "RUNNING"
            or len(current) != 1
            or current[0]["jid"] != job_id
            or current[0]["name"] != f"{key}-g{generation}"
            or current[0]["state"] != "RUNNING"
        ):
            detail["reason"] = "JOB_MISMATCH"
            continue
        check = fetch(f"{BASE}/jobs/{job_id}/checkpoints")
        latest = check["latest"]["completed"]
        if not latest:
            detail["reason"] = "NO_CHECKPOINT"
            continue
        stamp = now()
        age = stamp - latest["trigger_timestamp"] / 1000
        path = checkpoint(key, generation, job_id, latest, stamp)
        detail.update(
            checkpoint_id=latest["id"], age_seconds=round(age, 3), failed=check["counts"]["failed"]
        )
        if not path:
            detail["reason"] = "CHECKPOINT_INVALID"
            continue
        detail["healthy"] = True
        detail["checkpoint_path"] = path
    return valid and all(j["healthy"] for j in details["jobs"]), details
