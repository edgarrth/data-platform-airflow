-- Las versiones anteriores a esta migración conservan una edad desconocida.
ALTER TABLE control.gold_candidate ADD COLUMN retention_created_at timestamptz;
ALTER TABLE control.gold_candidate ALTER COLUMN retention_created_at SET DEFAULT clock_timestamp();
ALTER TABLE control.gold_candidate ADD COLUMN build_started_at timestamptz;
GRANT UPDATE(build_started_at) ON control.gold_candidate TO ingest;

CREATE TABLE control.maintenance_retention_approval (
    approval_id uuid PRIMARY KEY,
    scope text NOT NULL CHECK (scope IN ('UNSTARTED_GOLD','AIRFLOW_LOGS','ORPHAN_OPERATION_OBJECTS')),
    dry_run_id text NOT NULL UNIQUE,
    inventory_sha256 text NOT NULL CHECK (inventory_sha256 ~ '^[a-f0-9]{64}$'),
    actor name NOT NULL DEFAULT session_user,
    issued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    valid_until timestamptz NOT NULL,
    CHECK (valid_until > issued_at AND valid_until <= issued_at + interval '24 hours')
);
CREATE TRIGGER protect_maintenance_approval BEFORE INSERT OR UPDATE OR DELETE
ON control.maintenance_retention_approval FOR EACH ROW EXECUTE FUNCTION control.protect_staging_approval();

CREATE TABLE control.maintenance_retention_claim (
    approval_id uuid PRIMARY KEY REFERENCES control.maintenance_retention_approval,
    run_id text NOT NULL UNIQUE,
    scope text NOT NULL,
    inventory jsonb NOT NULL CHECK (jsonb_typeof(inventory)='array' AND jsonb_array_length(inventory) BETWEEN 1 AND 100)
);
GRANT SELECT ON control.maintenance_retention_approval,control.maintenance_retention_claim TO ingest;

CREATE FUNCTION control.claim_maintenance_retention(approval uuid, execution text, expected_scope text)
RETURNS jsonb LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE items jsonb;
BEGIN
    SELECT a.inventory INTO items FROM control.maintenance_retention_claim a
     WHERE a.approval_id=approval AND a.run_id=execution AND a.scope=expected_scope;
    IF FOUND THEN RETURN items; END IF;
    SELECT r.results->'inventory' INTO items FROM control.maintenance_retention_approval a
    JOIN control.operation_report r ON (r.process,r.run_id)=('P19',a.dry_run_id)
    WHERE a.approval_id=approval AND a.scope=expected_scope AND a.actor<>session_user
      AND a.valid_until>clock_timestamp() AND r.observed_at<=a.issued_at
      AND r.observed_at>clock_timestamp()-interval '24 hours'
      AND r.results->>'scope'=a.scope AND r.results->'dry_run'='true'::jsonb
      AND r.results->>'inventory_sha256'=a.inventory_sha256;
    IF NOT FOUND THEN RAISE EXCEPTION 'Inventario de mantenimiento sin autorización vigente'; END IF;
    INSERT INTO control.maintenance_retention_claim VALUES(approval,execution,expected_scope,items);
    RETURN items;
END $$;

CREATE FUNCTION control.retirable_gold(candidate control.gold_candidate) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog AS $$
    SELECT (candidate).built_at IS NULL AND (candidate).build_started_at IS NULL
      AND (candidate).snapshots IS NULL AND (candidate).retention_created_at<now()-interval '90 days'
      AND EXISTS (SELECT FROM control.gold_candidate g WHERE g.built_at IS NOT NULL
          AND g.retention_created_at>(candidate).retention_created_at)
      AND NOT EXISTS (SELECT FROM control.catalog_evidence e WHERE e.release_id=(candidate).release_id)
      AND NOT EXISTS (SELECT FROM control.metadata_outbox o WHERE o.event_id=(candidate).release_id)
$$;
CREATE FUNCTION control.prune_unstarted_gold(approval uuid, execution text) RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE items jsonb;
DECLARE affected integer;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('gold.build',0));
    items := control.claim_maintenance_retention(approval,execution,'UNSTARTED_GOLD');
    DELETE FROM control.gold_candidate g USING jsonb_array_elements(items) i
      WHERE g.release_id=(i->>'release_id')::uuid
        AND encode(g.input_hash,'hex')=i->>'input_hash'
        AND control.retirable_gold(g);
    GET DIAGNOSTICS affected = ROW_COUNT;
    IF affected<>jsonb_array_length(items) THEN
        RAISE EXCEPTION 'Cambió el inventario de candidatos autorizado';
    END IF;
    RETURN affected;
END $$;
REVOKE ALL ON FUNCTION control.claim_maintenance_retention(uuid,text,text),
    control.prune_unstarted_gold(uuid,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION control.claim_maintenance_retention(uuid,text,text),
    control.prune_unstarted_gold(uuid,text) TO ingest;

CREATE OR REPLACE VIEW ops_reporting.operations AS
 SELECT process,run_id,
 CASE WHEN process='P19' AND results->>'scope' IN (
       'P22_STAGING','UNSTARTED_GOLD','AIRFLOW_LOGS','ORPHAN_OPERATION_OBJECTS'
      ) THEN results - 'inventory' - 'approval_id'
      ELSE results END AS results,observed_at FROM control.operation_report;
