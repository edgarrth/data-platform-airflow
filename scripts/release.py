"""Publica únicamente un candidato con los 562 resultados íntegros de la misma suite."""

import json
import os
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from scripts.acceptance import load_matrix
from scripts.candidate import MAIL, PRIVATE, sha
from scripts.preflight import resources
from scripts.qualification import MODES, checksum, verify
from scripts.verify_candidate import unpack


def qualified(folder, candidate):
    expected = {(mode, row["id"]) for row in load_matrix() for mode in MODES}
    report = json.loads((folder / "results/acceptance.json").read_bytes())
    rows = report["results"]
    if len(expected) != 562 or len(rows) != len(expected) or report["counts"] != {"PASS": 562}:
        raise ValueError("Aceptación incompleta")
    for row in rows:
        mode, case = row["mode"], row["id"]
        if (mode, case) not in expected or row["status"] != "PASS" or row["candidate"] != candidate:
            raise ValueError("Resultado duplicado, ajeno o no aprobado")
        expected.remove((mode, case))
        if verify(folder, case, mode, candidate)[0] != "PASS":
            raise ValueError("La evidencia dejó de ser válida para " + case)


def publish(folder, path, candidate, elapsed):
    qualified(folder, candidate)
    target = path.with_name(path.name.removesuffix("-candidate.zip") + ".zip")
    with TemporaryDirectory(dir=path.parent) as temp:
        work = Path(temp)
        source = work / "source"
        if unpack(path, source) != candidate:
            raise ValueError("El candidato cambió después de la aceptación")
        manifest = json.loads((source / "MANIFEST.json").read_bytes())
        files = {name: (source / name).read_bytes() for name in manifest["sha256"]}
        for name in ["acceptance.xml", "acceptance.json"]:
            files["evidence/" + name] = (folder / "results" / name).read_bytes()
        scales = {}
        for mode in MODES:
            scales[mode] = []
            for scale in ("tiny", "small"):
                name = "workload-" + scale + ".json"
                proof = folder / mode / name
                detail = json.loads(proof.read_bytes())
                if (
                    verify(folder, "workload-" + scale, mode, candidate)[0] != "PASS"
                    or detail.get("scale") != scale
                ):
                    raise ValueError("Falta evidencia de escala " + scale)
                scales[mode].append(scale)
            startup = json.loads((folder / mode / "runtime/startup.json").read_bytes())
            if (
                startup["status"] != "PASS"
                or startup["candidate"] != candidate
                or not startup["ingestion"]
            ):
                raise ValueError("Ensayo de modalidad incompleto")
            files[f"evidence/{mode}/startup.json"] = json.dumps(startup, indent=2).encode()
            for spec in load_matrix():
                name = spec["id"] + ".json"
                row = json.loads((folder / mode / name).read_bytes())
                files[f"evidence/{mode}/index/{name}"] = json.dumps(row, indent=2).encode()
        files["evidence/environment.json"] = json.dumps(
            dict(
                date=datetime.now(UTC).isoformat(),
                duration_seconds=round(elapsed, 2),
                environment=resources(),
                modes=MODES,
                scales=scales,
                failures=0,
                limitations=[
                    "Laboratorio de datos sintéticos. Estrés opcional fuera de la certificación."
                ],
            ),
            indent=2,
            ensure_ascii=False,
        ).encode()
        if any(PRIVATE.search(b) or MAIL.search(b) for b in files.values()):
            raise ValueError("Datos privados en el paquete")
        hashes = {name: sha(content) for name, content in files.items()}
        files["MANIFEST.json"] = json.dumps(
            dict(
                status="RELEASE",
                candidate=candidate,
                design=manifest["design"],
                original_design_sha256=manifest["original_design_sha256"],
                sha256=hashes,
            ),
            indent=2,
            sort_keys=True,
        ).encode()
        staged = work / target.name
        with ZipFile(staged, "x") as archive:
            for name, content in files.items():
                entry = ZipInfo(name)
                entry.create_system = 3
                entry.external_attr = (0o100755 if name.endswith(".sh") else 0o100644) << 16
                archive.writestr(entry, content, compress_type=ZIP_DEFLATED, compresslevel=9)
        with ZipFile(staged) as bundle:
            if bundle.testzip() or bundle.namelist() != list(files):
                raise ValueError("Estructura final inválida")
            bundle.extractall(work / "verify")
        if any((work / "verify" / name).read_bytes() != body for name, body in files.items()):
            raise ValueError("Extracción final divergente")
        digest = checksum(staged)
        sidecar = staged.with_suffix(".zip.sha256")
        sidecar.write_text(f"{digest}  {target.name}\n")
        os.replace(staged, target)
        os.replace(sidecar, target.with_suffix(".zip.sha256"))
    print(target.name, digest)
