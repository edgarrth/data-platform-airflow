"""Índice local de evidencias. Los ensayos de G0 no conceden aceptación AT o FT."""

import json
from pathlib import Path
from xml.etree import ElementTree

from scripts.evidence import ROOT


def summary(root: Path = ROOT):
    latest = {}
    for path in sorted((root / "artifacts/evidence/G0").glob("*/*.json")):
        data = json.loads(path.read_text())
        if data["phase"] != "G0" or data["run_id"] != path.parent.name:
            raise ValueError(f"Evidencia fuera de contexto en {path}")
        name = path.stem
        if name == "preflight":
            name += "-" + data["mode"]
        latest[name] = (data, path.relative_to(root / "artifacts"))
    results = []
    total = bad = skips = 0
    for path in sorted((root / "artifacts/reports").glob("*.xml")):
        xml = ElementTree.parse(path).getroot()
        if xml.tag not in {"testsuite", "testsuites"}:
            continue
        tests = list(xml.iter("testcase"))
        failed = sum(any(case.find(k) is not None for k in ("failure", "error")) for case in tests)
        skipped = sum(case.find("skipped") is not None for case in tests)
        total += len(tests)
        bad += failed
        skips += skipped
        results.append(f"| [{path.stem}]({path.name}) | {len(tests)} | {failed} | {skipped} |")
    lines = [
        "# Evidencia local de G0",
        "",
        "Este índice reúne los últimos informes disponibles. Pueden proceder de ejecuciones y revisiones distintas. Los recuentos incluyen variantes del mismo ensayo. La aceptación integral de los 281 criterios permanece abierta.",
        "",
        "## Última ejecución de cada ensayo",
        "",
        "| Ensayo | Estado | Fecha UTC |",
        "|---|---|---|",
    ]
    for name, (detail, ref) in sorted(latest.items()):
        lines.append(
            f"| [{name}](../{ref}) | {detail.get('status', 'INVENTARIO' if name == 'inventory' else 'SIN ESTADO')} | {detail['observed_at']} |"
        )
        for issue in detail.get("blockers", []):
            lines.append(f"| ↳ {issue} | | |")
    lines.extend(
        [
            "",
            "## Informes JUnit",
            "",
            "| Archivo | Ejecuciones | Fallos y errores | Omitidas |",
            "|---|---:|---:|---:|",
            *results,
            f"| Total | {total} | {bad} | {skips} |",
            "",
        ]
    )
    return "\n".join(lines)


if __name__ == "__main__":
    output = ROOT / "artifacts/reports/g0.md"
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(summary())
    print(output.relative_to(ROOT))
