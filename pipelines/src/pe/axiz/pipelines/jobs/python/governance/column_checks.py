"""DQ-PPT sobre snapshots Silver completos. Sólo se exportan agregados."""

import math
import re

from .inventory import BASE, cuts
from .profiling import read_snapshot

PAYMENTS = "silver.payments"
TERMINALS = "silver.terminals"
RULES = {
    1: ("merchant_id", "Longitud del identificador de comercio igual a 9"),
    2: ("amount", "Máximo por moneda entre 5 y 1500"),
    3: ("amount", "Media por moneda entre 5 y 1500"),
    4: ("amount", "Mediana del ticket por moneda entre 5 y 1500"),
    5: ("amount", "Mínimo por moneda entre 5 y 1500"),
    6: ("authorization_id", "Cero referencias ausentes"),
    7: (
        "amount",
        "Suma capturada por autorización y moneda positiva y dentro del monto autorizado",
    ),
    8: ("amount", "Desviación poblacional por moneda entre 0 y 747.5"),
    9: (
        "location_code",
        "Haversine local. Terminal dentro de 500 m de la zona sintética LOC de Perú",
    ),
    10: ("amount", "Importe entre 5 y 1500 en el corpus base"),
    11: ("currency", "Sólo PEN o USD"),
    12: ("status", "Sin estados heredados VOID o CANCELLED"),
    13: ("transaction_id", "Identificador no nulo"),
    14: ("transaction_id", "Una fila por transacción"),
    15: ("merchant_id", "Patrón MER y cinco dígitos"),
    16: ("card_id", "No contiene secuencias de 13 a 19 dígitos"),
}


def distance(lat, lon, other_lat, other_lon):
    if not all(
        math.isfinite(n) and abs(n) <= bound
        for n, bound in ((lat, 90), (lon, 180), (other_lat, 90), (other_lon, 180))
    ):
        raise ValueError("Coordenada no válida")
    a, b = math.radians(lat), math.radians(other_lat)
    h = (
        math.sin((a - b) / 2) ** 2
        + math.cos(a) * math.cos(b) * math.sin(math.radians(lon - other_lon) / 2) ** 2
    )
    return 12742000 * math.asin(math.sqrt(min(1, h)))


def located(terminal, location):
    if not re.fullmatch(r"TERM-[0-9]{6}", terminal or "") or not re.fullmatch(
        r"LOC-([0-9]|1[0-9]|2[0-4])", location or ""
    ):
        return False
    number = int(terminal[5:])

    # Geografía de prueba fijada antes de leer la ubicación declarada por P06.
    def center(zone):
        return -12.10 + (zone // 5) * 0.02, -77.12 + (zone % 5) * 0.02

    lat, lon = center(number % 25)
    return distance(lat + (number % 7 - 3) * 0.001, lon, *center(int(location[4:]))) <= 500


def geography(conn, rel, stamp, rows):
    cursor = conn.execute(f"SELECT terminal_id,location_code FROM {rel} WHERE is_current")
    count = errors = 0
    while chunk := cursor.fetchmany(500):
        count += len(chunk)
        errors += sum(not located(*entry) for entry in chunk)
    if count > rows:
        raise ValueError("Más terminales actuales que registros")
    return stamp, {9: (count, errors)}


def payments(conn, rel, stamp, rows):
    checks = {
        1: "length(merchant_id)=9",
        6: "authorization_id IS NOT NULL",
        10: "amount BETWEEN 5 AND 1500",
        11: "currency IN ('PEN','USD')",
        12: "status NOT IN ('VOID','CANCELLED')",
        13: "transaction_id IS NOT NULL",
        15: "regexp_full_match(merchant_id,'MER-[0-9]{5}')",
        16: "NOT regexp_matches(card_id,'[0-9]{13,19}')",
    }
    metrics = [f"count(*)-count(*) FILTER (WHERE {expr})" for expr in checks.values()]
    n, duplicates, *failures = conn.execute(
        "SELECT count(*),count(*)-count(distinct transaction_id),"
        + ",".join(metrics)
        + " FROM "
        + rel
    ).fetchone()
    if n != rows:
        raise ValueError("Corte de pagos incompleto")
    result = {rule: (n, bad) for rule, bad in zip(checks, failures, strict=True)}
    result[14] = (n, duplicates)
    groups = conn.execute(f"""SELECT max(amount),avg(amount),median(amount),min(amount),stddev_pop(amount)
        FROM {rel} GROUP BY currency""").fetchall()
    for index, rule in enumerate((2, 3, 4, 5, 8)):
        low, high = (0, 747.5) if rule == 8 else (5, 1500)
        result[rule] = (
            len(groups),
            sum(g[index] is None or not low <= g[index] <= high for g in groups),
        )
    result[7] = (
        conn.execute(f"""SELECT count(*),count(*)-count(*) FILTER (WHERE total>0 AND total<=cap) FROM
       (SELECT sum(amount) total,min(authorized_amount) cap FROM {rel}
        WHERE status='CAPTURED' GROUP BY authorization_id,currency) s""").fetchone()
    )
    return stamp, result


def publish(client, table, snap, stamp, rule, counts, write):
    column, description = RULES[rule]
    n, errors = counts
    name = f"edep_dq_ppt_{rule:02}_v1"
    root = "dataQuality/"
    def_path = root + "testDefinitions"
    case_path = root + "testCases"
    link = f"<#E::table::{table}::columns::{column}>"
    fqn = f"{table}.{column}.{name}"
    definition = client.entity(def_path, name, missing=True)
    if not definition and write:
        definition = client.put(
            def_path,
            name=name,
            entityType="COLUMN",
            testPlatforms=["Other"],
            description=description,
        )
    case = client.entity(case_path, fqn, missing=True)
    if not case and write:
        case = client.put(
            case_path, name=name, testDefinition=name, entityLink=link, description=description
        )
    if (
        not definition
        or not case
        or case["fullyQualifiedName"] != fqn
        or case["entityLink"] != link
        or case["description"] != description
        or definition["description"] != description
    ):
        raise ValueError("Definición de calidad divergente " + name)
    target = root + "testCases/testCaseResults/" + fqn
    state = "Aborted" if not n else "Failed" if errors else "Success"
    message = f"DQ-PPT-{rule:02} v1 snapshot={snap} evaluated={n} errors={errors} threshold=0"

    def existing():
        return [
            row
            for row in client.get(target, startTs=stamp - 1, endTs=stamp + 1)["data"]
            if row["timestamp"] == stamp
        ]

    found = existing()
    if not found and write:
        client.call("POST", target, dict(timestamp=stamp, testCaseStatus=state, result=message))
        found = existing()
    if len(found) != 1 or found[0].get("result") != message or found[0]["testCaseStatus"] != state:
        raise ValueError("Resultado de calidad divergente " + name)
    return state


def evaluate(db, client, *, write):
    versions = cuts(db)
    results = {}
    for name, reader in ((PAYMENTS, payments), (TERMINALS, geography)):
        snap = versions[name]
        stamp, counts = read_snapshot(snap, name, reader)
        table = BASE + name
        if write:
            client.put(
                "dataQuality/testSuites/executable",
                name=table + ".testSuite",
                basicEntityReference=table,
                description="Controles por columna sobre el snapshot Silver del laboratorio",
            )
        for rule, pair in counts.items():
            results[rule] = publish(client, table, snap, stamp, rule, pair, write)
    if versions != cuts(db) or set(results) != set(RULES) or set(results.values()) != {"Success"}:
        raise ValueError(f"Corte sustituido o controles incompletos {results}")
    return len(results)
