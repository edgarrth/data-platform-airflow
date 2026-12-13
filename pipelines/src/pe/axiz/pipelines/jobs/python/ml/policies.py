"""Validación previa a todo uso de los umbrales operacionales de riesgo."""

import json

from jsonschema import Draft202012Validator


def validate_policy(policy, schema):
    # Las representaciones JSON no finitas se descartan antes del validador.
    json.dumps(policy, allow_nan=False)
    Draft202012Validator.check_schema(schema)
    Draft202012Validator(schema).validate(policy)
    if policy["psi_warning"] >= policy["psi_critical"]:
        raise ValueError("El umbral crítico de PSI debe superar al de advertencia")
    if policy["min_observations"] < 2 * policy["min_class"]:
        raise ValueError("La población mínima no admite ambas clases")
    if policy["candidate_thresholds"] != sorted(policy["candidate_thresholds"]):
        raise ValueError("Los umbrales de decisión deben ser crecientes")
    return policy


def load_policy(folder):
    return validate_policy(
        json.loads((folder / "model_policies.yaml").read_text()),
        json.loads((folder / "model_policies.schema.json").read_text()),
    )
