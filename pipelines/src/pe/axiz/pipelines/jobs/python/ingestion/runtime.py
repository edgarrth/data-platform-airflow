"""Adaptadores de ejecución. Se resuelven las conexiones sólo dentro de las tareas."""

from contextlib import ExitStack

import httpx

from . import bronze, customer_fx
from .connections import db, storage
from .reference_api import ContractError


def execute(operation, *args):
    from airflow.exceptions import AirflowFailException
    from airflow.sdk import Connection, get_current_context

    with ExitStack() as stack:
        conn = stack.enter_context(db())
        try:
            if operation in {"resolve_window", "fetch_profiles", "fetch_fx"}:
                api = Connection.get(bronze.SOURCE)
                client = stack.enter_context(
                    httpx.Client(
                        base_url=f"http://{api.host}:{api.port}",
                        headers={"Authorization": f"Bearer {api.password}"},
                        follow_redirects=False,
                        trust_env=False,
                        timeout=10.0,
                    )
                )
                if operation == "resolve_window":
                    response = client.get("/health/ready")
                    response.raise_for_status()
                    return bronze.resolve(
                        conn, get_current_context()["run_id"], response.json()["seed_id"]
                    )
            s3 = storage()
            stack.callback(s3.close)
            if operation in {"fetch_profiles", "fetch_fx"}:
                route = "customers" if operation == "fetch_profiles" else "fx-rates"
                return customer_fx.extract(conn, client, s3, args[0], route)
            handler = {
                "verify_responses": customer_fx.verify,
                "preserve_raw": customer_fx.preserve,
                "commit_bronze": customer_fx.publish,
                "emit_asset": customer_fx.check_asset,
            }[operation]
            return handler(conn, s3, *args)
        except (ContractError, bronze.StaleAttempt) as exc:
            raise AirflowFailException(str(exc)) from None
