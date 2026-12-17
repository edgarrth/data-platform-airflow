"""Alta inicial de roles de login. Las credenciales existentes no se reemplazan al reiniciar."""

from collections.abc import Mapping

import psycopg
from psycopg import sql

PREVIEW_ROLES = ("preview_reader", "preview_audit_writer")


def ensure_incident_roles(admin: psycopg.Connection) -> None:
    with admin.transaction():
        admin.execute("SELECT pg_advisory_xact_lock(hashtextextended('edep.quality.roles',0))")
        for name in ("quality_steward", "quality_owner", "alert_operator"):
            flags = admin.execute(
                """SELECT rolcanlogin OR rolsuper OR rolcreaterole OR rolcreatedb OR
                rolreplication OR rolbypassrls OR EXISTS (SELECT FROM pg_auth_members WHERE member=r.oid)
                FROM pg_roles r WHERE rolname=%s""",
                (name,),
            ).fetchone()
            if flags is None:
                admin.execute(sql.SQL("CREATE ROLE {} NOLOGIN").format(sql.Identifier(name)))
            elif flags[0]:
                raise PermissionError("Rol de incidentes incompatible " + name)


def ensure_preview_roles(admin: psycopg.Connection, passwords: Mapping[str, str]) -> None:
    with admin.transaction():
        admin.execute("SELECT pg_advisory_xact_lock(hashtextextended('edep.preview.roles', 0))")
        for name in PREVIEW_ROLES:
            flags = admin.execute(
                """
                SELECT rolcanlogin, rolsuper, rolcreaterole, rolcreatedb, rolreplication,
                       rolbypassrls, EXISTS (SELECT FROM pg_auth_members WHERE member = r.oid)
                FROM pg_roles AS r WHERE rolname = %s
            """,
                (name,),
            ).fetchone()
            if flags is None:
                if not passwords[name]:
                    raise ValueError("Se requiere una credencial privada para el visor")
                verifier = admin.pgconn.encrypt_password(
                    passwords[name].encode(), name.encode(), b"scram-sha-256"
                )
                admin.execute(
                    sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
                        sql.Identifier(name), sql.Literal(verifier.decode())
                    )
                )
            elif flags != (True, False, False, False, False, False, False):
                raise PermissionError("Privilegios de visor incompatibles")
        admin.execute("ALTER ROLE preview_reader SET default_transaction_read_only = on")
