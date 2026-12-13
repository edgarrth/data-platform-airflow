"""Reglas puras de observación y verificación SFTP de P30 y P01 a P03."""

from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import datetime
from enum import StrEnum
from typing import Self

from pe.axiz.data_engineering.streams import fingerprint as fingerprint


@dataclass(frozen=True)
class Policy:
    """Presupuesto de una ruta. Los tiempos se expresan en segundos."""

    poll: int
    observations: int
    quiet: int
    max_gap: int

    @classmethod
    def from_settings(cls, values: Mapping[str, str]) -> Self:
        """Lee la configuración compartida por Compose y host sin consultar el entorno al importar."""
        try:
            result = cls(
                *(
                    int(values[key])
                    for key in (
                        "SFTP_DISCOVERY_SECONDS",
                        "SFTP_STABLE_OBSERVATIONS",
                        "SFTP_QUIET_SECONDS",
                        "SFTP_MAX_OBSERVATION_GAP_SECONDS",
                    )
                )
            )
        except (ValueError, KeyError) as exc:
            raise ValueError("Revisar las cuatro propiedades de sondeo SFTP") from exc
        if result.poll % 60 or 3600 % result.poll:
            raise ValueError("El intervalo debe ser representable en minutos regulares de cron")
        return result

    def __post_init__(self) -> None:
        if self.poll <= 0 or self.observations < 2 or self.quiet < 0 or self.max_gap <= self.poll:
            raise ValueError("Política de estabilidad incoherente")


@dataclass(frozen=True)
class Attributes:
    """Atributos remotos de una ruta, sin depender del reloj del proveedor."""

    size: int
    mtime: int

    def __post_init__(self) -> None:
        if self.size < 0:
            raise ValueError("Tamaño negativo")


@dataclass(frozen=True)
class Observation:
    """Estado de una ruta dentro de una generación del registro durable."""

    attributes: Attributes
    changed_at: datetime
    last_seen: datetime
    counted_at: datetime
    count: int = 1
    had_gap: bool = False
    awaiting_extra: bool = False

    def eligible(self, policy: Policy, *, allow_empty: bool = False) -> bool:
        """Indica si puede reclamarse el candidato para descargarlo y verificarlo."""
        return (
            (self.attributes.size > 0 or allow_empty)
            and not self.awaiting_extra
            and self.count >= policy.observations
            and (self.last_seen - self.changed_at).total_seconds() >= policy.quiet
        )


def observe(
    previous: Observation | None, attrs: Attributes, now: datetime, policy: Policy
) -> Observation:
    """Incorpora sólo listados exitosos. Los fallos conservan la última observación."""
    if now.utcoffset() is None:
        raise ValueError("El tiempo de observación debe incluir zona horaria")
    if previous is not None and now < previous.last_seen:
        raise ValueError("Observación fuera de orden")
    if previous is None or attrs != previous.attributes:
        return Observation(attrs, now, now, now)
    # Tras un hueco la lectura que lo cierra no cuenta. La siguiente no tiene
    # separación máxima para evitar inanición con el worker saturado.
    gap = (now - previous.last_seen).total_seconds() >= policy.max_gap
    if gap and not previous.awaiting_extra:
        return replace(previous, last_seen=now, counted_at=now, had_gap=True, awaiting_extra=True)
    if (now - previous.counted_at).total_seconds() < policy.poll:
        return replace(previous, last_seen=now)
    return replace(
        previous, last_seen=now, counted_at=now, count=previous.count + 1, awaiting_extra=False
    )


class Verification(StrEnum):
    """Resultado de comparar bytes, independiente de la certificación de negocio."""

    RETRY = "RETRY"
    DUPLICATE = "DUPLICATE"
    REVISION_PENDING = "REVISION_PENDING"
    NO_BASELINE = "NO_BASELINE"


def verify(
    observation: Observation,
    after: Attributes,
    first: bytes,
    *,
    reread: bytes | None,
    committed: bytes | None,
) -> Verification:
    """Compara huellas de contenido de la misma ruta sin inferir el cierre del productor."""
    if any(len(item) != 32 for item in (first, reread, committed) if item is not None):
        raise ValueError("Se requiere una huella SHA-256 binaria")
    if observation.attributes != after or (observation.had_gap and reread is None):
        return Verification.RETRY
    if reread is not None and first != reread:
        return Verification.RETRY
    if committed is None:
        return Verification.NO_BASELINE
    return Verification.DUPLICATE if committed == first else Verification.REVISION_PENDING
