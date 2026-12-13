"""Cruce de los ledgers de Gold y de control con el contexto de consumo activo."""

import json
import subprocess
from pathlib import Path


def inspect():
    from pe.axiz.pipelines.jobs.python.processing.delivery import matches, outbound
    from pe.axiz.pipelines.jobs.python.semantic.engine import describe_model
    from pe.axiz.pipelines.jobs.python.semantic.release import connection
    from pe.axiz.pipelines.jobs.spark.runtime import control, warehouse

    with (
        control() as db,
        warehouse() as target,
        connection(reader=True) as reader,
        db.transaction(),
        target.transaction(),
        reader.transaction(),
    ):
        for conn in (db, target, reader):
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            conn.execute("SET LOCAL statement_timeout='10s'")
        context = describe_model(reader)
        active = target.execute("""SELECT r.release_id, r.publication_id,r.counts,r.snapshots FROM ops.active_release a
           JOIN ops.gold_release r ON a.publication_id=r.publication_id AND r.release_id::text=a.release_id
           JOIN ops.publication_ledger l ON a.publication_id=l.publication_id AND l.checksum=r.checksum
           WHERE a.dataset='payments' AND r.status='CERTIFIED'""").fetchone()
        if not active or str(active[0]) != context["gold_release_id"]:
            raise ValueError("Las versiones de consumo y Gold no coinciden")
        gold, publication, counts, snapshots = active
        inputs = db.execute(
            "SELECT silver,counts,snapshots FROM control.gold_candidate WHERE release_id=%s",
            (gold,),
        ).fetchone()
        if not inputs or inputs[1:] != (counts, snapshots):
            raise ValueError("Diferencias de versión entre la proyección y el candidato")
        silver = {}
        for name, item in inputs[0].items():
            snap, rows = db.execute(
                "SELECT snapshots,counts FROM control.silver_commit WHERE plan_id=%s",
                (item["plan"],),
            ).fetchone()
            if snap != item["snapshots"]:
                raise ValueError("Corte Silver sustituido")
            silver[name] = dict(snapshots=snap, rows=rows)
        deliveries = db.execute(
            """SELECT state,row_count,size_bytes,encode(checksum,'hex'),remote_path FROM control.delivery_registry
            WHERE publication_id=%s AND state='DELIVERED'""",
            (publication,),
        ).fetchall()
        if len(deliveries) != 1 or deliveries[0][1] != counts["fct_settlements"]:
            raise ValueError("La entrega SFTP no concuerda con el Gold activo")
        state, count, size, digest, remote = deliveries[0]
        if Path(remote).parent != Path("/outbound") or not remote.endswith(
            f"_{publication}.csv.gz"
        ):
            raise ValueError("Ruta de entrega ajena a la publicación")
        with outbound() as sftp:
            if not matches(sftp, remote, size, bytes.fromhex(digest)):
                raise ValueError("Archivo remoto ausente")
        coverage = dict(
            db.execute(
                """SELECT process,max(verified_count) FROM control.catalog_evidence
                                   WHERE release_id=%s GROUP BY process""",
                (gold,),
            ).fetchall()
        )
        if set(coverage) != {"G01", "G02", "G03", "G04"}:
            raise ValueError("Evidencia incompleta de gobierno")
        risk = db.execute(
            """SELECT dataset,sum(input_count),sum(output_count) FROM control.risk_publication GROUP BY 1 ORDER BY 1"""
        ).fetchall()
        decisions = db.execute("""SELECT c.model_id,c.candidate_id,validation_id,decision,metrics->>'count',metrics->>'auc',
          metrics->>'recall',generation FROM ml_control.candidate c LEFT JOIN ml_control.validation USING(candidate_id) LEFT JOIN ml_control.active a ON a.candidate_id=c.candidate_id ORDER BY c.model_id,trained_at""").fetchall()
        quality = db.execute(
            "SELECT dimension,status,count(*) FROM control.quality_result GROUP BY 1,2 ORDER BY 1,2"
        ).fetchall()
        return dict(
            gold=str(gold),
            semantic=context["semantic_release_id"],
            silver=silver,
            counts=counts,
            snapshots=snapshots,
            delivery=(state, count, size, digest),
            remote_verified=True,
            catalog=coverage,
            quality=quality,
            risk=risk,
            models=decisions,
        )


def main():
    from scripts.evidence import ROOT, record
    from scripts.status import COMPOSE

    raw = subprocess.run(
        [*COMPOSE, "exec", "-T", "airflow-worker", "python", "-B", "-"],
        input=Path(__file__).read_bytes(),
        stdout=subprocess.PIPE,
        check=True,
        cwd=ROOT,
        timeout=60,
    )
    result = json.loads(raw.stdout)
    path = record("release-audit", dict(status="PASS", **result))
    print(path.relative_to(ROOT), result["gold"], result["semantic"], result["delivery"][:3])
    lines = [
        "# Contraste de la publicación financiera",
        "",
        f"Gold `{result['gold']}` y versión semántica `{result['semantic']}`.",
        f"Entrega SFTP de {result['delivery'][1]} filas, {result['delivery'][2]} bytes y SHA-256 `{result['delivery'][3]}`.",
        "Se volvió a leer el archivo remoto por SFTP y se comprobó su tamaño y su huella frente al registro de entrega.",
        f"Se consultaron las bases de control y serving con transacciones de solo lectura. El [registro local](../../{path.relative_to(ROOT)}) incluye los snapshots y los recuentos de catálogo.",
        "",
        "| Tabla Gold | Filas | Snapshot |",
        "|---|---:|---|",
    ]
    for name, n in sorted(result["counts"].items()):
        lines.append(f"| {name} | {n} | {result['snapshots'][name]} |")
    lines += [
        "",
        "## Modelos registrados",
        "",
        "Las métricas corresponden a la muestra de validación de cada candidato. El estado de activación es independiente del resultado de M05.",
        "",
        "| Modelo | Candidato | Validación | M05 | Filas | AUC | Recall | Generación activa |",
        "|---|---|---|---|---:|---:|---:|---|",
    ]
    for row in result["models"]:
        lines.append(
            "| " + " | ".join("—" if value is None else str(value) for value in row) + " |"
        )
    dest = ROOT / ".validation/implementacion-v2.13"
    dest.mkdir(parents=True, exist_ok=True)
    (dest / "publicacion.md").write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    if __file__ == "<stdin>":
        print(json.dumps(inspect(), default=str, allow_nan=False))
    else:
        main()
