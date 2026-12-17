"""Historial de riesgo sintético. La función sólo entrega observaciones de origen."""

import math
from datetime import timedelta
from random import Random


def merchant_category(number):
    return str(5000 + number % 500)


def history(model):
    rng = Random(model.seed + 7103)
    stress = (
        Random(model.seed + 7104)
        if model.scenario in ("risk_stress_v1", "risk_concept_drift_v1")
        else None
    )
    # Cortes semanales durante dos años, con 13 semanas para observar los resultados.
    for week in range(105):
        day = model.start + timedelta(weeks=week - 104)
        for family, limit in (
            ("credit", min(200, model.counts["customers"])),
            ("merchant", model.counts["merchants"]),
            ("fraud", 300),
        ):
            for i in range(1, limit + 1):
                key = f"{family}-{week:03}-{i:05}"
                merchant = (
                    f"MER-{i:05}"
                    if family == "merchant"
                    else f"MER-{rng.randint(1, model.counts['merchants']):05}"
                )
                customer = (
                    f"CUST-{i:06}"
                    if family == "credit"
                    else f"CUST-{rng.randint(1, model.counts['customers']):06}"
                )
                exposure = round(rng.lognormvariate(6, 0.8), 2)
                activity = rng.randint(0, 50)
                ratio = round(rng.random(), 5)
                anomaly = int(rng.random() < 0.12)
                risk = (
                    2.7 * (ratio - 0.5)
                    + 1.65 * anomaly
                    + 0.03 * (activity - 25)
                    + 0.25 * math.sin(week / 8)
                )
                if family == "fraud":
                    risk += 0.0006 * min(exposure, 3000) - 4.95
                    horizon = 30
                    entity = f"TX-H-{week:03}-{i:05}"
                elif family == "credit":
                    risk -= 2.95
                    horizon = 90
                    entity = customer
                else:
                    risk -= 3.3
                    horizon = 60
                    entity = merchant
                bad = rng.random() < 1 / (1 + math.exp(-risk))
                available = day - timedelta(days=1)
                resolved = day + timedelta(days=horizon + rng.randint(0, 3))
                event_day = day + timedelta(days=rng.randint(1, horizon)) if bad else None
                status = "OPEN" if rng.random() < 0.02 else "FINAL"
                # Escenario alternativo. El flujo independiente conserva todas las
                # observaciones, fechas de corte y censuras de la población original.
                if stress is not None and family == "fraud":
                    campaign = anomaly and (activity >= 32 or ratio >= 0.75)
                    shifted_risk = risk + (5.0 if campaign else 0)
                    if model.scenario == "risk_concept_drift_v1" and week * 7 >= 565:
                        # Campaña posterior al holdout. Cambian los resultados,
                        # con las mismas observaciones y fechas de maduración.
                        shifted_risk = (
                            1.1 if not anomaly and activity <= 20 and ratio <= 0.55 else -6
                        )
                    bad = stress.random() < 1 / (1 + math.exp(-shifted_risk))
                    event_day = day + timedelta(days=stress.randint(1, horizon)) if bad else None
                # Los hechos de resultado no forman parte de la observación al corte.
                yield dict(
                    source_id=key,
                    family=family,
                    entity_id=entity,
                    merchant_id=merchant,
                    customer_id=customer,
                    t0=day.isoformat(),
                    observed_at=available.isoformat(),
                    available_at=available.isoformat(),
                    exposure=exposure,
                    activity=activity,
                    ratio=ratio,
                    anomaly=anomaly,
                    audit_group=f"G{i % 2}",
                    **({"merchant_category": merchant_category(i)} if family == "merchant" else {}),
                    outcome=dict(
                        status=status,
                        available_at=resolved.isoformat(),
                        event_date=event_day.isoformat()
                        if event_day and status == "FINAL"
                        else None,
                        days_past_due=90
                        if family == "credit" and bad and status == "FINAL"
                        else 30
                        if family == "merchant" and bad and status == "FINAL"
                        else 0,
                    ),
                )
