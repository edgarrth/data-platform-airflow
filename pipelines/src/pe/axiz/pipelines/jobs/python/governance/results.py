"""G03 y G04. Reconciliación de resultados preexistentes y contratos de tablas."""

import os
from pathlib import Path

import yaml

from . import column_checks
from .bindings import verify_contract, verify_table
from .inventory import BASE, cuts
from .lineage import EDGES, reconcile
from .ownership import verify_organization
from .profiling import PROFILES, profile
from .vocabulary import verify_vocabulary

QUALITY_CASE = "CRY-SFTP-01"


def trace(client, case, rule, phase, dimension, *, write):
    old = f"Resultados de {rule} calculados por P11 en {phase}"
    target = (
        old + f". Riesgo settlement.{dimension}. Control detectivo {rule}.{phase}. "
        "Responsable del dato finance_data. Responsable del control data_governance. "
        "Producto FinancialReconciliation. Consultar ops_reporting.quality_traceability "
        "en platform_control por evaluation_id para el lote, la ejecución y la resolución."
    )
    path = "dataQuality/testCases"
    if case.get("description") == old and write:
        client.patch(
            path,
            case["id"],
            [
                dict(op="test", path="/description", value=old),
                dict(op="replace", path="/description", value=target),
            ],
        )
        saved = client.entity(path, case["fullyQualifiedName"])
        if saved["id"] != case["id"]:
            raise ValueError("Sustitución de caso de calidad")
        case = saved
    if case.get("description") != target or case.get("deleted"):
        raise ValueError("Trazabilidad de control divergente " + rule)


def verify_controls(db, client):
    rows = db.execute(
        """SELECT DISTINCT q.rule_id,q.check_phase,q.dimension,q.rule_version
      FROM control.quality_result q JOIN control.quality_evaluation_plan p USING(plan_id)
      WHERE p.case_id=%s""",
        (QUALITY_CASE,),
    ).fetchall()
    if not rows:
        raise ValueError("Sin controles verificables")
    for rule, phase, dimension, version in rows:
        fqn = BASE + f"silver.settlements.edep_{rule}_{phase}_v{version}"
        case = client.entity("dataQuality/testCases", fqn)
        trace(client, case, rule, phase, dimension, write=False)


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
    definitions = yaml.safe_load(
        (
            Path(os.getenv("EDEP_QUALITY", "/opt/edep/quality"))
            / "dimensions/dimension_mapping.yaml"
        ).read_bytes()
    )
    cases = {}
    count = 0
    for identity, rule, phase, dimension, state, denominator, errors, ended, version in rows:
        name = f"edep_{rule}_{phase}_v{version}"
        if name not in cases:
            dimension_label = definitions[dimension]
            native = (
                {"dataQualityDimension": dimension_label["native"]}
                if dimension_label["native"]
                else {}
            )
            definition = client.entity(root + "testDefinitions", name, missing=True) or client.put(
                root + "testDefinitions",
                name=name,
                entityType="TABLE",
                testPlatforms=["Other"],
                description=f"Control {rule} sobre liquidaciones. Dimensión {dimension_label['label']}, fase {phase}.",
                **native,
            )
            case = client.entity(root + "testCases", fqn + "." + name, missing=True) or client.put(
                root + "testCases",
                name=name,
                testDefinition=definition["fullyQualifiedName"],
                entityLink=f"<#E::table::{fqn}>",
                description=f"Resultados de {rule} calculados por P11 en {phase}",
                **native,
            )
            trace(client, case, rule, phase, dimension, write=True)
            cases[name] = case["fullyQualifiedName"]
        target = root + "testCases/testCaseResults/" + cases[name]
        stamp = int(ended.timestamp() * 1000)
        status = {"PASS": "Success", "FAIL": "Failed"}.get(state, "Aborted")
        detail = f"evaluation_id={identity} evaluated={denominator} errors={errors} state={state}"

        def exists(path=target, ts=stamp, expected=detail, expected_status=status):
            data = client.get(path, startTs=ts - 1, endTs=ts + 1)["data"]
            for item in data:
                if item["timestamp"] == ts:
                    if item.get("result") != expected or item["testCaseStatus"] != expected_status:
                        raise ValueError("Colisión de fecha entre evaluaciones de calidad")
                    return True
            return False

        if not exists():
            client.call("POST", target, dict(timestamp=stamp, testCaseStatus=status, result=detail))
            if not exists():
                raise ValueError("Resultado no visible " + str(identity))
        count += 1
    if not count:
        raise ValueError("G03 requiere resultados de calidad")
    for name in PROFILES:
        profile(db, client, name, write=True)
    return count + len(PROFILES) + column_checks.evaluate(db, client, write=True)


def contracts(db, client, *, write=True):
    from .attestation import attest
    from .inventory import link_physical

    ids = {}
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
        )
        if not contract and not write:
            raise ValueError("Falta el contrato vigente de " + name)
        contract = contract or client.put(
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
        if confirmed.get("deleted") or confirmed["id"] != contract["id"]:
            raise ValueError("Contrato eliminado o sustituido")
        ids[name] = confirmed["id"]
        assets[name] = item
    for src, dst in EDGES:
        if src not in assets or dst not in assets:
            raise ValueError(f"Falta un activo de linaje entre {src} y {dst}")
        reconcile(client, assets[src], assets[dst], write=False)
    if write:
        link_physical(db, client, assets, write=False)
    for name in PROFILES:
        profile(db, client, name, write=False)
    verify_controls(db, client)
    column_checks.evaluate(db, client, write=False)
    attest(db, names, assets, ids, write=write)
    return len(assets)
