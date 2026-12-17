"""AT-148. Separar las tablas del corte G04 del universo global nativo."""

import json
from contextlib import closing


def inspect():
    from pe.axiz.pipelines.jobs.python.governance import insights
    from pe.axiz.pipelines.jobs.python.governance.bindings import RISK, TABLE_TERMS
    from pe.axiz.pipelines.jobs.python.governance.catalog import Catalog
    from pe.axiz.pipelines.jobs.python.governance.fields import RISK_EVALUATION_MART, RISK_MARTS
    from pe.axiz.pipelines.jobs.python.governance.inventory import BASE, cuts
    from pe.axiz.pipelines.jobs.python.semantic.model import RISK_VIEWS, VIEWS
    from pe.axiz.pipelines.jobs.spark.runtime import control

    risk_tables = RISK | set(RISK_MARTS.values()) | {RISK_EVALUATION_MART}
    expected = TABLE_TERMS.keys() - risk_tables - VIEWS.keys() - RISK_VIEWS.keys()

    def financial_cut(db):
        return {
            key: snap for key, snap in cuts(db).items() if key.split(".", 1)[1] not in risk_tables
        }

    with control() as db, closing(Catalog()) as client:
        db.execute("SET default_transaction_read_only=on")
        versions = financial_cut(db)
        if {k.split(".", 1)[1] for k in versions} != expected:
            raise ValueError("Corte financiero distinto del inventario")
        app = client.entity("apps", insights.APP)
        modules = app["appConfiguration"]["moduleConfiguration"]
        run = db.execute("""SELECT results FROM control.operation_report WHERE process='G04'
                AND observed_at>=clock_timestamp()-interval '24 hours' ORDER BY observed_at DESC LIMIT 1""").fetchone()[
            0
        ]
        history = client.get("apps/name/" + insights.APP + "/status", limit=25)["data"]
        if not any(
            r.get("startTime") == run["start"]
            and r.get("endTime") == run["end"]
            and r.get("status") == "success"
            and r.get("appId") == app["id"] == run["app_id"]
            and r.get("runType") == "OnDemandJob"
            and r["successContext"]["stats"]["jobStats"] == run["stats"]
            for r in history
        ):
            raise ValueError("Ejecución de Insights sin correspondencia")
        goals = insights.check_goals(client, run["start"])
        assets = []
        for key, snapshot in sorted(versions.items()):
            item = client.entity("tables", BASE + key, fields="owners")
            assets.append(
                dict(
                    fqn=item["fullyQualifiedName"],
                    id=item["id"],
                    snapshot=snapshot,
                    owners=[x["name"] for x in item.get("owners", [])],
                    described=bool(item.get("description")),
                )
            )
        if versions != financial_cut(db):
            raise ValueError("Versión de G04 sustituida")
        return dict(
            assets=assets,
            expected=sorted(expected),
            native=run,
            latest=goals,
            activity=modules["appAnalytics"]["enabled"],
            filters=modules["dataAssets"]["entities"],
            enabled=app["enabled"] and modules["dataAssets"]["enabled"],
        )


def covered(data):
    if "error" in data:
        return False
    rows = data["assets"]
    stats = data["native"]["stats"]
    return (
        data["enabled"]
        and data["activity"]
        and "all" in data["filters"]
        and stats["failedRecords"] == 0
        and stats["successRecords"] == stats["totalRecords"] > 0
        and set(data["latest"]) == set(data["native"]["goals"]) == {"owner", "description"}
        and all(
            g["id"] == data["native"]["goals"][k]["id"]
            and g["result"]
            and all(0 <= float(r["value"]) <= 100 for r in g["result"])
            for k, g in data["latest"].items()
        )
        and len(rows) == len({r["id"] for r in rows}) == len(set(data["expected"])) == 25
        and sorted(r["fqn"].split(".")[-1] for r in rows) == data["expected"]
        and all(r["described"] and len(r["owners"]) == 1 and r["snapshot"] for r in rows)
    )


if __name__ == "__main__":
    print(json.dumps(inspect()))
