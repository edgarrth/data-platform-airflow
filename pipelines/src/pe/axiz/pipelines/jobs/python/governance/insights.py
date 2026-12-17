"""Objetivos nativos de OpenMetadata. El inventario EDEP tiene su propio denominador."""

import time

APP = "DataInsightsApplication"
GOALS = ("description", "owner")
RULE = dict(
    name="trigger_owned_insights",
    effect="allow",
    resources=["app"],
    operations=["Trigger"],
    condition="isOwner()",
)


def goal(field):
    return dict(
        name=f"edep_{field}_coverage",
        description=f"Cobertura global de {field} en OpenMetadata. Meta del 100 %. El inventario obligatorio EDEP se concilia aparte.",
        dataInsightChart=f"percentage_of_data_asset_with_{field}_kpi",
        metricType="PERCENTAGE",
        targetValue=100,
    )


def check_goals(client, since=None):
    now = int(time.time() * 1000)
    ids = {}
    for field in GOALS:
        expected = goal(field)
        item = client.entity("kpi", expected["name"], fields="*")
        item["dataInsightChart"] = item["dataInsightChart"]["name"]
        if {o["name"] for o in item["owners"]} != {"data_governance"}:
            raise ValueError("Objetivo sin responsable")
        if (
            any(item.get(k) != v for k, v in expected.items())
            or not item["startDate"] <= now < item["endDate"]
        ):
            raise ValueError("Objetivo ausente, vencido o divergente " + field)
        ids[field] = dict(id=item["id"], deadline=item["endDate"])
        if since is not None:
            result = item.get("kpiResult") or {}
            if result.get("timestamp", 0) < since or not result.get("targetResult"):
                raise ValueError("Resultado de KPI anterior a la ejecución")
            ids[field]["result"] = result["targetResult"]
    return ids


def configure(admin, user):
    app = admin.entity("apps", APP, fields="owners")
    if not app.get("enabled"):
        raise ValueError("Data Insights deshabilitado")
    if not app.get("owners"):
        admin.patch(
            "apps",
            app["id"],
            [dict(op="add", path="/owners", value=[dict(type="user", id=user["id"])])],
        )
        app = admin.entity("apps", APP, fields="owners")
    if {o["id"] for o in app["owners"]} != {user["id"]}:
        raise PermissionError("Revisar propiedad de Data Insights")
    owner = admin.entity("teams", "data_governance")
    start = int(time.time() // 86400) * 86400000
    for field in GOALS:
        body = goal(field)
        if not admin.entity("kpi", body["name"], missing=True):
            admin.call(
                "POST",
                "kpi",
                dict(
                    **body,
                    startDate=start,
                    endDate=start + 365 * 86400000,
                    owners=[dict(type="team", id=owner["id"])],
                ),
            )
    check_goals(admin)


def latest(client):
    runs = client.get("apps/name/" + APP + "/status", limit=1)["data"]
    return runs[0] if runs else {}


def refresh(client, timeout=180):
    app = client.entity("apps", APP)
    if not app.get("enabled"):
        raise ValueError("Data Insights deshabilitado")
    check_goals(client)
    previous = latest(client)
    if previous.get("status") in {"running", "started", "pending"}:
        raise RuntimeError("Data Insights en curso")
    client.call("POST", "apps/trigger/" + APP, {})
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        run = latest(client)
        if run.get("startTime", 0) > previous.get("startTime", 0) and run.get("endTime"):
            stats = (run.get("successContext") or {}).get("stats", {}).get("jobStats", {})
            if (
                run["runType"] != "OnDemandJob"
                or run["appId"] != app["id"]
                or run["status"] != "success"
                or stats.get("failedRecords") != 0
                or not stats.get("successRecords")
                or stats["successRecords"] != stats["totalRecords"]
            ):
                raise ValueError("Data Insights sin ejecución satisfactoria")
            return dict(
                app_id=app["id"],
                start=run["startTime"],
                end=run["endTime"],
                goals=check_goals(client, run["startTime"]),
                stats=stats,
                scope="openmetadata",
            )
        time.sleep(2)
    raise TimeoutError("Data Insights sin nueva ejecución")


def report(db, client):
    from psycopg.types.json import Jsonb

    with db.transaction():
        db.execute("SELECT pg_advisory_xact_lock(hashtextextended('edep.insights',0))")
        result = refresh(client)
        db.execute(
            "INSERT INTO control.operation_report(process,run_id,results) VALUES('G04',%s,%s)",
            (APP + "/" + str(result["start"]), Jsonb(result)),
        )
