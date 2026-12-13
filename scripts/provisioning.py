"""AT-89. Inventario de Grafana y accesibilidad de las rutas publicadas."""

import json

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
            raise RuntimeError("Datasource sin respuesta " + uid)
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


def main():
    import httpx

    ready = json.loads((ROOT / "artifacts/reports/startup/ready.json").read_bytes())
    if set(ready["routes"].values()) != ROUTES.keys():
        raise ValueError("El inventario de endpoints cambió")
    routes = {}
    with httpx.Client(timeout=15, trust_env=False) as client:
        for port, route in ROUTES.items():
            url = f"http://127.0.0.1:{port}/" + route
            routes[url] = client.get(url).raise_for_status().status_code
    key = (ROOT / ".secrets/platform/runtime/grafana_admin").read_text().strip()
    with httpx.Client(
        base_url="http://127.0.0.1:3000/api", auth=("admin", key), timeout=15, trust_env=False
    ) as api:
        data = inspect(api, ready["dashboards"])
    print(record("provisioning", dict(status="PASS", routes=routes, **data)).relative_to(ROOT))


if __name__ == "__main__":
    main()
