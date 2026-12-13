"""Evidencias locales sin reutilizar nombres de ejecuciones anteriores."""

import json
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]


def record(name: str, data: dict[str, object]) -> Path:
    """Persiste un resultado G0 independiente y devuelve su ruta."""
    now = datetime.now(UTC)
    run_id = f"{now:%Y%m%dT%H%M%SZ}-{uuid4().hex}"
    folder = ROOT / "artifacts/evidence/G0" / run_id
    folder.mkdir(parents=True, mode=0o700)
    path = folder / f"{name}.json"
    result = {**data, "run_id": run_id, "observed_at": now.isoformat(), "phase": "G0"}
    path.write_text(json.dumps(result, indent=2, ensure_ascii=False, allow_nan=False) + "\n")
    return path
