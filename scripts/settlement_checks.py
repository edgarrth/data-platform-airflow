"""AT-184. Trazabilidad del único flujo protegido sin extraer contenido de las cuentas."""

import json
import re
from uuid import UUID

import yaml

from scripts.evidence import ROOT

RECEIPTS = """
WITH incoming AS (
 SELECT o.dataset_id,f.batch_id,c.capture_id,s.emitted_at,s.consumed_at,
   f.sha256=decode(m.oracle->'sftp'->>split_part(f.remote_path,'/',-1),'hex') AS original,
   c.contract_version='2' AND f.remote_path LIKE '%.csv'
    AND c.ciphertext_sha256<>f.sha256 AND c.ciphertext_bytes>f.bytes
    AND c.keyset_ref='settlements_raw' AND x.operation_id IS NOT NULL AS encrypted
 FROM control.file_registry f JOIN control.sftp_observation o ON o.candidate_id=f.batch_id
 JOIN control.sftp_signal s USING(candidate_id)
 JOIN control.data_publication d ON d.batch_id=f.batch_id AND d.dataset=o.dataset_id
   AND d.target_type='BRONZE' AND d.status='COMMITTED'
 LEFT JOIN control.sftp_capture c USING(file_id)
 LEFT JOIN control.crypto_operation x ON x.capture_id=c.capture_id AND x.batch_id=f.batch_id
   AND x.actor='P01' AND x.case_id='CRY-SFTP-01' AND x.operation='ENCRYPT_RAW'
   AND x.result='SUCCESS' AND x.code='VERIFIED'
 CROSS JOIN control.seed_manifest m
 WHERE o.status='RAW_COMMITTED' AND f.source_id='sftp_settlements'
)
SELECT json_build_object('expected',(m.counts->>'files')::int,
 'captures',(m.oracle->>'captures')::int,
 'seed_files',(SELECT count(*) FROM jsonb_each(m.oracle->'sftp')),
 'files',(SELECT count(DISTINCT batch_id) FROM incoming),
 'matched',(SELECT count(*) FROM incoming WHERE original AND emitted_at IS NOT NULL AND consumed_at IS NOT NULL),
 'encrypted',(SELECT count(DISTINCT batch_id) FROM incoming WHERE dataset_id='settlements' AND encrypted),
 'original_routes',(SELECT json_agg(DISTINCT dataset_id ORDER BY dataset_id)
      FROM incoming WHERE capture_id IS NULL))
 FROM control.seed_manifest m
"""

QUALITY = """
WITH approved AS (
 SELECT q.batch_id,q.plan_id,min(t.run_id) AS silver_run FROM control.quality_evaluation_plan q
 JOIN control.quality_result t USING(plan_id)
 JOIN control.sftp_capture c ON c.capture_id=q.batch_id
 WHERE q.case_id='CRY-SFTP-01' AND q.layer='SILVER' AND q.status='APPROVED'
   AND q.variant='baseline' AND q.input_refs->>'ciphertext_sha256'=encode(c.ciphertext_sha256,'hex')
 GROUP BY q.plan_id
 HAVING count(*)=jsonb_array_length(q.expected_rules) AND count(DISTINCT t.run_id)=1
    AND bool_and(t.status='PASS' AND t.dag_id='settlements_silver' AND t.evaluated=t.total)
)
SELECT json_build_object('release',g.release_id,'silver',s.plan_id,
 'approved',(SELECT count(DISTINCT a.batch_id) FROM approved a
    JOIN jsonb_array_elements(s.inputs->'publications'->'settlements') b ON b->>'batch'=a.batch_id::text
    WHERE a.silver_run=s.plan_id::text),
 'projected',(g.counts->>'fct_settlements')::bigint)
 FROM control.gold_candidate g
 JOIN control.financial_reconciliation r USING(reconciliation_id)
 JOIN control.silver_plan s ON r.settlements=s.plan_id AND s.dataset='settlements'
 WHERE r.outcome='PASS' AND g.silver->'settlements'->>'plan'=s.plan_id::text
 AND g.release_id='{release}' AND g.built_at IS NOT NULL
"""

FIELDS = """
SELECT json_build_object('total',count(*),'protected',count(*) FILTER (
    WHERE octet_length(beneficiary_account_ciphertext)>0
    AND beneficiary_account_masked='SYN-ACCT-********'
    AND crypto_contract_version='2' AND crypto_keyset_ref='settlements_field'))
 FROM gold_store.fct_settlements WHERE gold_release_id='{release}'
"""


def covered(data):
    if "error" in data or not data.get("quality"):
        return False
    incoming = data["receipts"]
    quality = data["quality"]
    fields = data["fields"]
    return (
        0 < incoming["expected"] == incoming["encrypted"] == quality["approved"]
        and incoming["files"] == incoming["matched"] == incoming["seed_files"]
        and incoming["original_routes"] == ["adjustments", "fees"]
        and 0
        < incoming["captures"]
        == quality["projected"]
        == fields["total"]
        == fields["protected"]
        and data["protected_routes"] == ["settlements"]
        and data["extra_dependencies"] == []
    )


def audit(dc, invoke, release):
    release = str(UUID(release))

    def read(db, role, sql):
        return json.loads(
            invoke(
                [
                    *dc,
                    "exec",
                    "-T",
                    "postgres-platform",
                    "psql",
                    "-XAtq",
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-U",
                    role,
                    "-d",
                    db,
                    "-c",
                    "BEGIN READ ONLY;" + sql.format(release=release) + ";ROLLBACK;",
                ]
            )
        )

    routes = yaml.safe_load((ROOT / "infrastructure/config/sftp/ingestion.yaml").read_text())[
        "routes"
    ]
    extra = set()
    for path in (ROOT / "locks").glob("requirements-*.lock"):
        for line in path.read_text().splitlines():
            package = line.partition("==")[0].strip().lower()
            if re.fullmatch(r"[a-z0-9_.-]*(?:pgp|gnupg|kms)[a-z0-9_.-]*", package):
                extra.add(package)
    # El acceso al diario de cifrado queda limitado al controlador externo.
    # El rol de ingesta tiene INSERT, sin concederle SELECT sobre el diario.
    return dict(
        receipts=read("platform_control", "postgres", RECEIPTS),
        quality=read("platform_control", "ingest", QUALITY),
        fields=read("warehouse", "publisher", FIELDS),
        protected_routes=[
            name for name, route in routes.items() if route["protection"] == "CRY-SFTP-01"
        ],
        extra_dependencies=sorted(extra),
    )
