"""Resolución de ventanas lógicas sin recurrir a la fecha lógica de Airflow."""

from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

LIMA = ZoneInfo("America/Lima")


@dataclass(frozen=True)
class Window:
    window_id: str
    business_date: date
    start: datetime | None
    end: datetime
    as_of: datetime
    source: str
    inputs: tuple[str, ...]
    business_timezone: str = "America/Lima"
    policy_version: str = "1"

    def __post_init__(self) -> None:
        if not self.window_id or not self.inputs or not all(self.inputs):
            raise ValueError("Falta la identidad de la ventana")
        if any(dt.utcoffset() != timedelta(0) for dt in (self.start, self.end, self.as_of) if dt):
            raise ValueError("Las marcas de control deben estar en UTC")
        if self.start is not None and self.start >= self.end:
            raise ValueError("Intervalo vacío o invertido")


class WindowResolver:
    @staticmethod
    def extraction(
        *,
        batch_id: str,
        checkpoint: datetime | None,
        upper: datetime,
        source_id: str,
        overlap: timedelta = timedelta(minutes=15),
    ) -> Window:
        if upper.utcoffset() is None or overlap < timedelta(0):
            raise ValueError("Frontera de extracción inválida")
        if checkpoint is not None and (checkpoint.utcoffset() is None or checkpoint >= upper):
            raise ValueError("El cursor debe ser anterior al corte")
        end = upper.astimezone(UTC)
        start = checkpoint.astimezone(UTC) - overlap if checkpoint else None
        return Window(
            batch_id,
            (end - timedelta(microseconds=1)).astimezone(LIMA).date(),
            start,
            end,
            end,
            "checkpoint",
            (source_id,),
        )

    @staticmethod
    def financial_day(day: date, *, as_of: datetime, inputs: tuple[str, ...]) -> Window:
        start = datetime.combine(day, time.min, LIMA).astimezone(UTC)
        return Window(
            day.isoformat(), day, start, start + timedelta(days=1), as_of, "source_contract", inputs
        )
