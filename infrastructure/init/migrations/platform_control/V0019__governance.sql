CREATE TABLE control.catalog_evidence(
 release_id uuid NOT NULL REFERENCES control.gold_candidate, process text NOT NULL CHECK(process IN ('G01','G02','G03','G04')),
 snapshot_hash bytea NOT NULL CHECK(octet_length(snapshot_hash)=32), run_id text NOT NULL,
 verified_count bigint NOT NULL CHECK(verified_count>0),verified_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(release_id,process,run_id));
CREATE VIEW ops_reporting.catalog AS SELECT process,max(verified_at) last_verified FROM control.catalog_evidence GROUP BY process;
CREATE TABLE control.release_delivery(
  publication_id uuid PRIMARY KEY REFERENCES control.gold_candidate, target_id text NOT NULL, contract_version text NOT NULL,
  reconciled_at timestamptz NOT NULL DEFAULT clock_timestamp(), UNIQUE(publication_id,target_id)
);
