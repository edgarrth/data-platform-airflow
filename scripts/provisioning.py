"""AT-89. Inventario de Grafana y accesibilidad de las rutas publicadas."""

import json
import time

import httpx

from scripts.evidence import ROOT, record

ROUTES = {
    8080: "api/v2/monitor/health",
    8000: "health/ready",
    8585: "healthcheck",
    3000: "api/health",
    9090: "-/ready",
    8025: "api/v1/info",
    8081: "overview",
}
SOURCES = {
    "edep-postgres-ops": "postgres-platform:5432",
    "edep-prometheus": "http://prometheus:9090",
}


class DatasourceUnavailable(RuntimeError):
    pass


def inspect(api, expected):
    sources = api.get("datasources").raise_for_status().json()
    if len(sources) != 2 or {s["uid"]: s["url"] for s in sources} != SOURCES:
        raise ValueError("Grafana debe consultar exclusivamente operaciones y Prometheus")
    pg = next(s for s in sources if s["uid"] == "edep-postgres-ops")
    if pg["jsonData"]["database"] != "platform_control" or pg["user"] != "grafana_reader":
        raise ValueError("Conexión de monitorización no autorizada")
    for uid in SOURCES:
        if (
            api.get("datasources/uid/" + uid + "/health").raise_for_status().json()["status"]
            != "OK"
        ):
            raise DatasourceUnavailable("Datasource sin respuesta " + uid)
    dashboards = api.get("search", params={"type": "dash-db"}).raise_for_status().json()
    uids = {d["uid"] for d in dashboards}
    if len(uids) != 9 or len(dashboards) != 9 or uids != set(expected):
        raise ValueError("Inventario de dashboards inesperado")
    boards = {}
    for uid in sorted(uids):
        board = api.get("dashboards/uid/" + uid).raise_for_status().json()["dashboard"]
        if board["uid"] != uid or board["time"] != {"from": "now-24h", "to": "now"}:
            raise ValueError("Ventana o identificador incorrecto en " + uid)
        boards[uid] = board["time"]
    return dict(dashboards=boards, datasources=SOURCES, database=pg["jsonData"]["database"])


def datasource_identity(api):
    result = (
        api.post(
            "ds/query",
            json={
                "from": "now-5m",
                "to": "now",
                "queries": [
                    {
                        "refId": "A",
                        "datasource": {
                            "uid": "edep-postgres-ops",
                            "type": "grafana-postgresql-datasource",
                        },
                        "rawSql": "SELECT current_user::text AS reader, current_database()::text AS database",
                        "format": "table",
                        "rawQuery": True,
                        "intervalMs": 1000,
                        "maxDataPoints": 1,
                    }
                ],
            },
        )
        .raise_for_status()
        .json()["results"]["A"]
    )
    if result.get("error") or len(result["frames"]) != 1:
        return None
    columns = result["frames"][0]["data"]["values"]
    if columns != [["grafana_reader"], ["platform_control"]]:
        return None
    return [col[0] for col in columns]


def observe(ready, grafana_key):
    routes = {}
    with httpx.Client(timeout=15, trust_env=False) as client:
        for port, route in ROUTES.items():
            url = f"http://127.0.0.1:{port}/" + route
            routes[url] = client.get(url).raise_for_status().status_code
    with httpx.Client(
        base_url="http://127.0.0.1:3000/api",
        auth=("admin", grafana_key),
        timeout=15,
        trust_env=False,
    ) as api:
        data = inspect(api, ready["dashboards"])
        try:
            data["datasource_identity"] = datasource_identity(api)
        except (KeyError, ValueError, TypeError, httpx.HTTPError):
            data["datasource_identity"] = None
    return dict(routes=routes, **data)


def main():
    ready = json.loads((ROOT / "artifacts/reports/startup/ready.json").read_bytes())
    if set(ready["routes"].values()) != ROUTES.keys():
        raise ValueError("El inventario de endpoints cambió")
    key = (ROOT / ".secrets/platform/runtime/grafana_admin").read_text().strip()
    for delay in (3, 6, 12, None):
        try:
            data = observe(ready, key)
            print(record("provisioning", dict(status="PASS", **data)).relative_to(ROOT))
            return
        except (DatasourceUnavailable, httpx.TransportError, httpx.HTTPStatusError) as error:
            if delay is None or (
                isinstance(error, httpx.HTTPStatusError)
                and error.response.status_code not in {429, 500, 502, 503, 504}
            ):
                raise
            time.sleep(delay)


if __name__ == "__main__":
    main()
