"""FT-20 en el proyecto temporal. La revocación nunca se confirma."""

import json
import re

STATEMENTS = """
BEGIN;
SET LOCAL lock_timeout='2s';
SET LOCAL statement_timeout='5s';
SET LOCAL ROLE semantic_reader;
SELECT json_build_object('release', semantic_release_id, 'digest',manifest_sha256,
    'rows',(SELECT count(*) FROM semantic.payment_activity)) FROM semantic.release_context;
RESET ROLE;
REVOKE SELECT ON semantic.payment_activity FROM semantic_reader;
SET LOCAL ROLE semantic_reader;
DO $test$
BEGIN
    IF current_user <> 'semantic_reader' THEN
        RAISE EXCEPTION 'Consumidor incorrecto';
    END IF;
    BEGIN
        PERFORM transaction_id FROM semantic.payment_activity LIMIT 1;
        RAISE EXCEPTION 'El consumidor retuvo acceso';
    EXCEPTION WHEN insufficient_privilege THEN
        PERFORM set_config('edep.denied',SQLSTATE,true);
    END;
END $test$;
SELECT json_build_object('role',current_user,'denied',current_setting('edep.denied'));
ROLLBACK;
BEGIN READ ONLY;
SET LOCAL ROLE semantic_reader;
SELECT json_build_object('release', semantic_release_id, 'digest',manifest_sha256,
    'rows',(SELECT count(*) FROM semantic.payment_activity)) FROM semantic.release_context;
ROLLBACK;
"""


def check(project, dc, invoke, platform, mode, baseline):
    if not re.fullmatch(r"edep-test-[0-9a-f]{16}", project) or dc[-2:] != ["-p", project]:
        raise ValueError("Prueba restringida al proyecto temporal")
    result = invoke(
        [
            *dc,
            "exec",
            "-T",
            "postgres-platform",
            "psql",
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            "postgres",
            "-d",
            "warehouse",
            "-c",
            STATEMENTS,
        ]
    )
    before, denial, after = map(json.loads, result.splitlines())
    if (
        denial != {"role": "semantic_reader", "denied": "42501"}
        or before != after
        or not before["digest"]
        or before["rows"] != baseline["views"]["payment_activity"]["rows"]
        or before["release"] != baseline["semantic"]
    ):
        raise ValueError("Cambio de permisos o versión no verificado")
    # De nuevo como lector real y publicador del catálogo. Las columnas,
    # el linaje y los identificadores de los contratos deben seguir coincidiendo.
    observed = json.loads(
        invoke(
            [platform, "-m", "scripts.financial_trial", "--mode", mode, "--project", project], 360
        )
    )
    if baseline != observed:
        raise ValueError("Cambio en la evidencia tras recuperar la consulta")
    return dict(before=before, denial=denial, after=after, views=observed["views"])
