"""P07. Páginas de disputas del mismo snapshot y bytes BSON de origen."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from bson import ObjectId
from bson.codec_options import CodecOptions
from bson.raw_bson import RawBSONDocument


@dataclass(frozen=True)
class Position:
    instant: datetime
    key: str | ObjectId

    def __post_init__(self):
        if self.instant.utcoffset() is None or self.instant.microsecond % 1000:
            raise ValueError("Se requiere fecha BSON UTC con precisión de milisegundos")
        if not isinstance(self.key, (str, ObjectId)) or not self.key:
            raise ValueError("Identificador documental incompatible")


@dataclass(frozen=True)
class Read:
    until: datetime
    last: Position | None
    pages: int
    count: int


def snapshot(
    client,
    collection,
    consume,
    *,
    mode,
    checkpoint=None,
    upper=None,
    overlap=timedelta(minutes=15),
    page_size=500,
    max_pages=10000,
    max_page_bytes=8 * 2**20,
):
    if collection not in ("disputes", "investigations") or mode not in (
        "full",
        "snapshot",
        "incremental",
    ):
        raise ValueError("Ruta de MongoDB desconocida")
    if (mode == "incremental") != (checkpoint is not None):
        raise ValueError("Se requiere checkpoint exclusivamente para el delta")
    if not 1 <= page_size <= 5000 or max_pages < 1 or max_page_bytes < 1 or overlap < timedelta(0):
        raise ValueError("Presupuesto de paginación inválido")
    if upper is None:
        upper = client.admin.command("hello")["localTime"].replace(tzinfo=UTC)
    if (
        upper.utcoffset() is None
        or upper.microsecond % 1000
        or (checkpoint and checkpoint.instant > upper)
    ):
        raise ValueError("Ventana inválida")
    source = client.source_disputes.get_collection(
        collection,
        codec_options=CodecOptions(document_class=RawBSONDocument, tz_aware=True, tzinfo=UTC),
    )
    lower = checkpoint
    count = pages = 0
    with client.start_session(snapshot=True) as session:
        while True:
            query = {"updated_at": {"$lte": upper}}
            if lower:
                if not pages and overlap:
                    query["updated_at"]["$gte"] = lower.instant - overlap
                else:
                    query["$or"] = [
                        {"updated_at": {"$gt": lower.instant}},
                        {"updated_at": lower.instant, "_id": {"$gt": lower.key}},
                    ]
            docs = (
                source.find(query, session=session)
                .sort([("updated_at", 1), ("_id", 1)])
                .limit(page_size)
                .max_time_ms(30000)
            )
            records = []
            size = 0
            with docs:
                for item in docs:
                    size += len(item.raw)
                    if size > max_page_bytes:
                        raise ValueError("Página BSON fuera de presupuesto")
                    pos = Position(item["updated_at"], item["_id"])
                    if lower and type(pos.key) is not type(lower.key):
                        raise ValueError("Tipos de clave mezclados en la misma colección")
                    records.append(item.raw)
                    lower = pos
            if not records:
                break
            if pages >= max_pages:
                raise ValueError("Demasiadas páginas BSON")
            consume(pages, b"".join(records))
            count += len(records)
            pages += 1
            if len(records) < page_size:
                break
    if checkpoint and (lower.instant, lower.key) < (checkpoint.instant, checkpoint.key):
        lower = checkpoint
    return Read(upper, lower, pages, count)
