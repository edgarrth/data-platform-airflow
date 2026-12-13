"""G03 y G04. Reconciliación de resultados preexistentes y contratos de tablas."""

from .bindings import verify_contract, verify_table
from .inventory import BASE, cuts
from .lineage import EDGES, reconcile
from .ownership import verify_organization
from .profiling import profile_settlements
from .vocabulary import verify_vocabulary

QUALITY_CASE = "CRY-SFTP-01"


def quality(db, client):
    fqn = BASE + "silver.settlements"
    root = "dataQuality/"
    client.put(
        root + "testSuites/executable",
        name=fqn + ".testSuite",
        basicEntityReference=fqn,
        description="Pruebas previas al commit de liquidaciones",
    )
    rows = db.execute(
        """SELECT q.evaluation_id,q.rule_id,q.check_phase,q.dimension,q.status,q.evaluated,q.numerator,
        q.finished_at,q.rule_version FROM control.quality_result q JOIN control.quality_evaluation_plan p USING(plan_id)
        WHERE p.case_id=%s ORDER BY q.finished_at""",
        (QUALITY_CASE,),
    ).fetchall()
    cases = {}
    count = 0
    for identity, rule, phase, dimension, state, denominator, errors, ended, version in rows:
        name = f"edep_{rule}_{phase}_v{version}"
        if name not in cases:
            definition = client.entity(root + "testDefinitions", name, missing=True) or client.put(
                root + "testDefinitions",
                name=name,
                entityType="TABLE",
                testPlatforms=["Other"],
                description=f"Control {rule} sobre liquidaciones. Dimensión {dimension}, fase {phase}.",
            )
            case = client.entity(root + "testCases", fqn + "." + name, missing=True) or client.put(
                root + "testCases",
                name=name,
                testDefinition=definition["fullyQualifiedName"],
                entityLink=f"<#E::table::{fqn}>",
                description=f"Resultados de {rule} calculados por P11 en {phase}",
            )
            cases[name] = case["fullyQualifiedName"]
        target = root + "testCases/testCaseResults/" + cases[name]
        stamp = int(ended.timestamp() * 1000)
        status = {"PASS": "Success", "FAIL": "Failed"}.get(state, "Aborted")
        detail = f"evaluation_id={identity} evaluated={denominator} errors={errors} state={state}"

        def exists(path=target, ts=stamp, expected=detail, expected_status=status):
            data = client.get(path, startTs=ts - 1, endTs=ts + 1)["data"]
            return any(
                item["timestamp"] == ts
                and item.get("result") == expected
                and item["testCaseStatus"] == expected_status
                for item in data
            )

        if not exists():
            client.call("POST", target, dict(timestamp=stamp, testCaseStatus=status, result=detail))
            if not exists():
                raise ValueError("Resultado no visible " + str(identity))
        count += 1
    if not count:
        raise ValueError("G03 requiere resultados de calidad")
    profile_settlements(db, client)
    return count + 1


def contracts(db, client):
    verify_organization(client)
    verify_vocabulary(client)
    names = cuts(db)
    assets = {}
    for name in names:
        item = client.entity(
            "tables", BASE + name, fields="columns,owners,tags,domains,dataProducts"
        )
        verify_table(item)
        if not all(item.get(k) for k in ("owners", "tags", "domains", "dataProducts")):
            raise ValueError("Ficha de gobierno incompleta")
        contract = client.get(
            "dataContracts/entity", entityId=item["id"], entityType="table", missing=True
        ) or client.put(
            "dataContracts",
            name="edep_" + name.replace(".", "_"),
            description=f"Esquema verificado de {name} para el laboratorio",
            entity=dict(id=item["id"], type="table"),
            schema=[
                {
                    k: c[k]
                    for k in ("name", "dataType", "dataTypeDisplay", "precision", "scale")
                    if k in c
                }
                for c in item["columns"]
            ],
        )
        confirmed = client.get("dataContracts/" + contract["id"])
        verify_contract(item, confirmed)
        assets[name] = item
    for src, dst in EDGES:
        if src not in assets or dst not in assets:
            raise ValueError(f"Falta un activo de linaje {src} → {dst}")
        reconcile(client, assets[src], assets[dst], write=False)
    return len(assets)
