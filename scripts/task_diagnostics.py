"""Conservar sólo identificadores técnicos y clases de excepción del ensayo temporal."""

import json
import re
from pathlib import Path


def failures(root):
    result = []
    for path in sorted(root.glob("dag_id=*/run_id=*/task_id=*/**/attempt=*.log")):
        if not path.is_file() or path.is_symlink() or root.resolve() not in path.resolve().parents:
            continue
        dag, _, task, *_ = path.relative_to(root).parts
        if not all(re.fullmatch(r"(dag_id|task_id)=[\w.-]{1,250}", v) for v in (dag, task)):
            continue
        if not re.fullmatch(r"attempt=\d+\.log", path.name):
            continue
        with path.open("rb") as stream:
            stream.seek(max(0, path.stat().st_size - 65536))
            tail = stream.read(65536).decode(errors="replace")
        # Spark escribe INFO y WARN en stderr. El nivel del recolector por sí solo
        # no identifica un fallo de la tarea.
        if not re.search(
            r'"error_detail"\s*:\s*\[\s*\{|Traceback \(most recent call last\)|"exception"\s*:',
            tail,
        ):
            continue
        classes = sorted(
            set(re.findall(r"\b[A-Z]\w{0,75}(?:Error|Exception|Violation|Timeout)\b", tail))
        )
        if re.search(r'"level"\s*:\s*"error"|Traceback \(most recent call last\)', tail, re.I):
            result.append(
                dict(dag=dag[7:], task=task[8:], attempt=path.stem[8:], exceptions=classes)
            )
    return result


if __name__ == "__main__":
    print(json.dumps(failures(Path("/opt/airflow/logs"))))
