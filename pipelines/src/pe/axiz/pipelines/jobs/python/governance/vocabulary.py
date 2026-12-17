"""Vocabulario de pagos. Las claves conservan los FQN de los activos existentes."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Term:
    title: str
    synonym: str
    definition: str
    related: tuple[str, ...] = ()


GLOSSARY = "EdepFinanzas"
TERMS = {
    "RendimientoModelo": Term(
        "Rendimiento de modelo",
        "Model performance",
        "Evaluación de decisiones históricas sobre resultados maduros, por versión, canal y cohorte.",
    ),
    "Correspondencia": Term(
        "Correspondencia de claves",
        "Key mapping",
        "Equivalencia explícita entre una clave con sistema de origen y una entidad canónica durante un período.",
        ("Cliente", "Comercio"),
    ),
    "IngresoMensual": Term(
        "Ingreso mensual",
        "Monthly income",
        "Ingreso regular mensual sintético en PEN, excluidos los desembolsos crediticios. Un valor desconocido no equivale a cero.",
        ("Cliente",),
    ),
    "Cliente": Term(
        "Cliente",
        "Customer",
        "Persona o entidad sintética que utiliza los servicios de pago.",
        ("Tarjeta",),
    ),
    "Tarjeta": Term(
        "Tarjeta",
        "Card",
        "Instrumento de pago identificado por una referencia sintética.",
        ("Autorizacion",),
    ),
    "Comercio": Term(
        "Comercio",
        "Merchant",
        "Establecimiento que acepta pagos y recibe liquidaciones.",
        ("Liquidacion",),
    ),
    "Terminal": Term(
        "Terminal",
        "Terminal de pago",
        "Dispositivo de aceptación asociado al comercio.",
        ("Comercio",),
    ),
    "Autorizacion": Term(
        "Autorización",
        "Authorization",
        "Solicitud de permiso para efectuar un pago, con decisión e importe en su moneda.",
        ("Pago",),
    ),
    "Pago": Term(
        "Pago",
        "Payment",
        "Transacción identificada de forma única que puede quedar capturada o revertida.",
        ("Captura", "Reversion"),
    ),
    "Captura": Term(
        "Pago capturado",
        "Captured Payment",
        "Pago capturado dentro de la autorización",
        ("ImporteBruto",),
    ),
    "Reversion": Term(
        "Reversión", "Reversal", "Operación que revierte un pago registrado.", ("Pago",)
    ),
    "ImporteBruto": Term(
        "Importe bruto",
        "Gross Amount",
        "Importe previo a comisiones y ajustes, expresado en la moneda de la operación.",
        ("Moneda",),
    ),
    "Comision": Term(
        "Comisión",
        "Fee",
        "Importe que se descuenta por el procesamiento de un pago.",
        ("Liquidacion",),
    ),
    "Ajuste": Term(
        "Ajuste",
        "Adjustment",
        "Corrección monetaria incluida en la liquidación o aplicada con posterioridad.",
        ("Liquidacion",),
    ),
    "Liquidacion": Term(
        "Liquidación",
        "Settlement",
        "Neto informado tras comisiones y ajustes incluidos",
        ("NetoLiquidado",),
    ),
    "NetoLiquidado": Term(
        "Neto de liquidación",
        "Net Settlement",
        "Importe bruto menos comisiones más ajustes aplicables al corte. El neto vigente incluye los posteriores.",
        ("Comision", "Ajuste"),
    ),
    "Disputa": Term("Disputa", "Dispute", "Reclamación asociada a una captura", ("Captura",)),
    "Contracargo": Term(
        "Contracargo",
        "Chargeback",
        "Disputa resuelta en contra del comercio, identificada como LOST.",
        ("Disputa",),
    ),
    "FechaNegocio": Term(
        "Fecha de negocio",
        "Business Date",
        "Día al que se imputa la operación. Para autorizaciones se toma la fecha de Lima.",
    ),
    "Moneda": Term(
        "Moneda", "Currency", "Unidad monetaria que delimita qué importes son sumables."
    ),
    "TipoCambio": Term(
        "Tipo de cambio",
        "FX Rate",
        "Unidades de moneda destino por unidad de moneda origen para una fecha de negocio.",
        ("Moneda", "FechaNegocio"),
    ),
    "TasaAprobacion": Term(
        "Tasa de aprobación",
        "Approval Rate",
        "Porcentaje de autorizaciones aprobadas sobre las elegibles por fecha y moneda. Sin denominador el resultado es nulo.",
        ("Autorizacion",),
    ),
    "TicketPromedio": Term(
        "Ticket promedio",
        "Average Ticket",
        "Importe capturado dividido entre capturas del mismo grupo y moneda.",
        ("Captura",),
    ),
    "Conciliacion": Term(
        "Conciliación",
        "Reconciliation",
        "Comparación de los netos informados y esperados considerando los ajustes.",
        ("Liquidacion",),
    ),
    "CuentaCredito": Term(
        "Cuenta de crédito",
        "Credit Account",
        "Unidad de exposición crediticia observada en un corte histórico.",
        ("Cliente",),
    ),
    "Cuota": Term(
        "Cuota",
        "Installment",
        "Obligación parcial de pago con vencimiento propio.",
        ("CuentaCredito",),
    ),
    "ResultadoFraude": Term(
        "Resultado de fraude",
        "Fraud Outcome",
        "Resultado observado tras el horizonte de maduración de un caso de fraude.",
        ("Pago",),
    ),
    "ResultadoComercio": Term(
        "Resultado de riesgo del comercio",
        "Merchant Risk Outcome",
        "Resultado observado de la obligación de un comercio tras su periodo de maduración.",
        ("Comercio",),
    ),
}

# Las etiquetas de la primera versión siguen existiendo para preservar referencias.
CLASSIFICATIONS = {
    "EdepProteccion": (
        "Clasificación operativa del laboratorio",
        False,
        {
            "Sintetico": "Datos del laboratorio de tipo Sintetico",
            "Restringido": "Datos del laboratorio de tipo Restringido",
        },
    ),
    "Layer": (
        "Etapa de procesamiento en el lakehouse.",
        True,
        {
            "Bronze": "Ingesta en el formato de origen.",
            "Silver": "Datos conformados y validados.",
            "Gold": "Hechos, dimensiones y agregados.",
            "Semantic": "Vistas de consumo con contrato.",
        },
    ),
    "Sensitivity": (
        "Sensibilidad operativa del contenido sintético.",
        True,
        {
            "Internal": "Datos de uso interno del laboratorio.",
            "Restricted": "Consumo restringido de identificadores, custodia o riesgo.",
        },
    ),
    "CDE": (
        "Elementos esenciales para los controles de datos.",
        True,
        {
            "Critical": "Atributo crítico declarado en el contrato de gobierno.",
        },
    ),
    "SyntheticPII": (
        "Semejanza con información personal en datos ficticios.",
        False,
        {
            "Identifier": "Posible identificador sintético sujeto a revisión.",
        },
    ),
    "Lifecycle": (
        "Estado funcional del activo.",
        True,
        {
            "Candidate": "Vista candidata pendiente de publicación.",
            "Published": "Vista publicada para consumo.",
        },
    ),
    "Purpose": (
        "Uso previsto del activo.",
        False,
        {
            "Payments": "Operaciones y análisis de pagos sintéticos.",
            "Risk": "Evaluación de riesgos sobre históricos sintéticos.",
        },
    ),
}


def related_names(item):
    return {r["term"]["fullyQualifiedName"] for r in item.get("relatedTerms", [])}


def ensure_vocabulary(admin):
    """Bootstrap de definiciones. Las tareas de publicación no reciben permisos de administración."""
    for name, (description, exclusive, tags) in CLASSIFICATIONS.items():
        current = admin.entity("classifications", name, missing=True)
        if not current:
            admin.put(
                "classifications", name=name, description=description, mutuallyExclusive=exclusive
            )
        elif (
            current.get("mutuallyExclusive", False) != exclusive
            or current["description"] != description
        ):
            raise ValueError("Clasificación preexistente incompatible " + name)
        for tag, detail in tags.items():
            fqn = name + "." + tag
            current = admin.entity("tags", fqn, missing=True)
            if not current:
                admin.put("tags", classification=name, name=tag, description=detail)
            elif current["description"] != detail:
                raise ValueError("Etiqueta preexistente incompatible " + fqn)
    if not admin.entity("glossaries", GLOSSARY, missing=True):
        admin.put("glossaries", name=GLOSSARY, description="Vocabulario financiero sintético")
    for name, term in TERMS.items():
        fqn = GLOSSARY + "." + name
        item = admin.entity("glossaryTerms", fqn, fields="synonyms", missing=True)
        if not item:
            admin.put(
                "glossaryTerms",
                glossary=GLOSSARY,
                name=name,
                displayName=term.title,
                synonyms=[term.synonym],
                description=term.definition,
            )
        elif item["description"] != term.definition:
            raise ValueError("Revisar definición de negocio divergente " + fqn)
        elif term.synonym not in item.get("synonyms", []):
            admin.patch(
                "glossaryTerms",
                item["id"],
                [
                    dict(op="test", path="/version", value=item["version"]),
                    dict(
                        op="add", path="/synonyms", value=[*item.get("synonyms", []), term.synonym]
                    ),
                ],
            )
    for name, term in TERMS.items():
        if not term.related:
            continue
        item = admin.entity(
            "glossaryTerms",
            GLOSSARY + "." + name,
            fields="relatedTerms,synonyms,reviewers,owners,references",
        )
        missing = {GLOSSARY + "." + k for k in term.related} - related_names(item)
        if missing:
            if any(item.get(key) for key in ("reviewers", "owners", "references")):
                raise ValueError("Revisar relaciones manuales en " + item["fullyQualifiedName"])
            admin.put(
                "glossaryTerms",
                glossary=GLOSSARY,
                name=name,
                displayName=item.get("displayName") or term.title,
                description=term.definition,
                synonyms=item["synonyms"],
                relatedTerms=sorted(related_names(item) | missing),
            )
    verify_vocabulary(admin)


def verify_vocabulary(client):
    for key, term in TERMS.items():
        fqn = GLOSSARY + "." + key
        item = client.entity("glossaryTerms", fqn, fields="relatedTerms,synonyms")
        if (
            item.get("deleted")
            or item.get("disabled")
            or item.get("entityStatus") != "Approved"
            or item["fullyQualifiedName"] != fqn
            or item["description"] != term.definition
            or term.synonym not in item.get("synonyms", [])
            or not {GLOSSARY + "." + k for k in term.related} <= related_names(item)
        ):
            raise ValueError("Término incompleto " + fqn)
