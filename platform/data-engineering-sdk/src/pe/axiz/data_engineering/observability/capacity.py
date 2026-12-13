"""Mediciones para G0 a partir de marcas reales en segundos sobre un reloj común."""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from itertools import pairwise
from math import ceil, isfinite
from typing import Literal


@dataclass(frozen=True)
class SlotUse:
    """Intervalo de uso de un único slot, incluido el arranque de la tarea."""

    ready: float
    start: float
    end: float

    def __post_init__(self) -> None:
        if (
            not all(map(isfinite, (self.ready, self.start, self.end)))
            or not self.ready <= self.start < self.end
        ):
            raise ValueError("Marcas de ejecución inconsistentes")


@dataclass(frozen=True)
class PoolStats:
    """Ocupación temporal y demoras de tareas iniciadas durante la medición."""

    occupancy: float
    peak: int
    p95: float | None
    p99: float | None

    def within_budget(self, pool: Literal["control_plane", "heavy_compute"]) -> bool:
        """D-72 permite el límite exacto de 70 %. D-74 lo excluye."""
        if self.peak != 1:
            raise ValueError("Se requiere evidencia de ejecución de un pool de un slot")
        return self.occupancy <= 0.70 if pool == "control_plane" else self.occupancy < 0.70


def measure_pool(uses: Iterable[SlotUse], begin: float, end: float, slots: int) -> PoolStats:
    """Recorta los intervalos en los bordes y rechaza solapamientos imposibles."""
    if slots < 1 or not isfinite(begin) or not isfinite(end) or begin >= end:
        raise ValueError("Ventana o capacidad inválida")
    delays: list[float] = []
    events: list[tuple[float, int]] = []
    busy = 0.0
    for task in uses:
        left, right = max(begin, task.start), min(end, task.end)
        if left >= right:
            continue
        busy += right - left
        events.extend(((left, 1), (right, -1)))
        if task.start >= begin:
            delays.append(task.start - task.ready)
    if not events:
        raise ValueError("No hay actividad medible en el intervalo")
    active = peak = 0
    # Al mismo instante se termina antes de empezar, con intervalos [inicio, fin).
    for _, delta in sorted(events):
        active += delta
        peak = max(peak, active)
    if peak > slots:
        raise ValueError("El solapamiento supera los slots disponibles")
    delays.sort()

    def rank(percent: int) -> float | None:
        return delays[ceil(percent * len(delays) / 100) - 1] if delays else None

    return PoolStats(busy / ((end - begin) * slots), peak, rank(95), rank(99))


def max_observation_gap(times: Sequence[float], begin: float, end: float) -> float:
    """Máximo intervalo entre sondeos exitosos por ruta, incluidos los dos bordes."""
    if not (isfinite(begin) and isfinite(end) and begin < end) or not all(map(isfinite, times)):
        raise ValueError("Tiempos inválidos")
    observations = sorted(set(times))
    if not observations or observations[0] > begin or observations[-1] < end:
        raise ValueError("Se requieren observaciones a ambos lados de la medición")
    return max(b - a for a, b in pairwise(observations) if a < end and b > begin)


def measure_heavy(uses: Iterable[SlotUse], closures: Sequence[float]) -> PoolStats:
    """Mide el único slot compartido sobre la unión de intervalos entre cierres."""
    if len(set(closures)) < 2 or not all(map(isfinite, closures)):
        raise ValueError("Faltan cierres reales en instantes diferentes")
    return measure_pool(uses, min(closures), max(closures), slots=1)
