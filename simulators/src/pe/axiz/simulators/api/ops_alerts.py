"""Recepción local de alertas. Sólo confirma IDs existentes en el ledger."""

import logging
import secrets
from typing import Annotated
from uuid import UUID

import psycopg
from fastapi import APIRouter, Depends, Header, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field

LOGGER = logging.getLogger(__name__)


class Alert(BaseModel):
    model_config = ConfigDict(extra="forbid")
    alert_id: UUID
    payload_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


def receipt(db, key):
    row = db.execute(
        """SELECT payload_sha256,received_at FROM control.alert_delivery
           WHERE alert_id=%s AND channel='local_webhook'""",
        (key,),
    ).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Alerta no recibida")
    return dict(alert_id=str(key), payload_sha256=row[0].hex(), received_at=row[1].isoformat())


def router(connection, token_file):
    def authorize(request: Request):
        try:
            token = token_file.read_bytes().strip()
        except OSError:
            raise HTTPException(status_code=503, detail="Receptor local no configurado") from None
        header = request.headers.get("authorization", "").encode("latin-1")
        if len(token) < 32 or not secrets.compare_digest(header, b"Bearer " + token):
            LOGGER.warning("Autenticación rechazada en el receptor local de alertas")
            raise HTTPException(status_code=401, detail="Se requiere la identidad de alertas")

    api = APIRouter(prefix="/lab/ops/alerts", dependencies=[Depends(authorize)])

    @api.post("")
    def receive(payload: Alert, x_alert_reservation: Annotated[UUID, Header()]):
        try:
            with connection() as db, db.transaction():
                accepted = db.execute(
                    "SELECT control.receive_alert_delivery(%s,%s,%s)",
                    (payload.alert_id, bytes.fromhex(payload.payload_sha256), x_alert_reservation),
                ).fetchone()[0]
                if not accepted:
                    raise HTTPException(
                        status_code=409, detail="Reserva o huella de alerta divergente"
                    )
                return receipt(db, payload.alert_id)
        except (OSError, psycopg.Error):
            raise HTTPException(
                status_code=503, detail="Acuse temporalmente no disponible"
            ) from None

    @api.get("/{alert_id}")
    def received(alert_id: UUID):
        try:
            with connection() as db:
                return receipt(db, alert_id)
        except (OSError, psycopg.Error):
            raise HTTPException(
                status_code=503, detail="Acuse temporalmente no disponible"
            ) from None

    return api
