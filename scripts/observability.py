"""Comprueba las consultas realmente desplegadas y el historial de correo local."""

import json
import time

import httpx

from scripts.evidence import ROOT, record


def main():
    password = (ROOT / ".secrets/platform/runtime/grafana_admin").read_text().strip()
    contact = next(
        line.split("=", 1)[1]
        for line in (ROOT / ".env").read_text().splitlines()
        if line.startswith("EDEP_ALERT_TO=")
    )
    end = int(time.time() * 1000)
    inventory = {}
    with httpx.Client(
        base_url="http://127.0.0.1:3000/api", trust_env=False, timeout=30, auth=("admin", password)
    ) as api:
        for path in sorted((ROOT / "infrastructure/config/grafana/dashboards").glob("*.json")):
            dash = api.get("/dashboards/uid/" + path.stem).raise_for_status().json()["dashboard"]
            if not dash.get("editable"):
                raise ValueError("Tablero de sólo lectura")
            results = []
            for panel in dash["panels"]:
                if not panel.get("targets"):
                    continue
                queries = [
                    dict(target, intervalMs=60000, maxDataPoints=1440)
                    for target in panel["targets"]
                ]
                response = api.post(
                    "/ds/query",
                    json={"queries": queries, "from": str(end - 86400000), "to": str(end)},
                )
                for target in queries:
                    result = response.json().get("results", {}).get(target["refId"], {})
                    if (
                        not response.is_success
                        or not result
                        or result.get("error")
                        or result.get("status", 200) >= 400
                    ):
                        raise ValueError(
                            f"{path.stem}/{panel['id']} {response.status_code} {str(result.get('error', ''))[:130]}"
                        )
                    results.append({"panel": panel["id"], "frames": len(result.get("frames", []))})
            inventory[path.stem] = dict(queries=results, version=dash["version"])
        groups = (
            api.get("/prometheus/grafana/api/v1/rules").raise_for_status().json()["data"]["groups"]
        )
        rules = {
            r["name"]: r["health"] for g in groups if g["name"] == "edep-ops" for r in g["rules"]
        }
    if len(inventory) != 9 or len(rules) < 2 or set(rules.values()) != {"ok"}:
        raise ValueError("Faltan dashboards o evaluaciones de reglas")
    statuses = set()
    with httpx.Client(base_url="http://127.0.0.1:8025", trust_env=False, timeout=10) as mail:
        for item in (
            mail.get("/api/v1/messages", params={"limit": 100})
            .raise_for_status()
            .json()["messages"]
        ):
            if "Fallos o retrasos de Airflow" not in item["Subject"] or contact not in {
                a["Address"] for a in item["To"]
            }:
                continue
            message = mail.get("/api/v1/message/" + item["ID"]).raise_for_status().json()
            if "127.0.0.1:8080" not in json.dumps(message):
                continue
            if item["Subject"].startswith("[FIRING"):
                statuses.add("FIRING")
            if item["Subject"].startswith("[RESOLVED"):
                statuses.add("RESOLVED")
    status = "PASS" if statuses == {"FIRING", "RESOLVED"} else "SIN CICLO COMPLETO"
    path = record(
        "observability",
        dict(status=status, dashboards=inventory, rules=rules, mailpit=sorted(statuses)),
    )
    print(
        path.relative_to(ROOT),
        sum(len(v["queries"]) for v in inventory.values()),
        "consultas",
        status,
    )
    if status != "PASS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
