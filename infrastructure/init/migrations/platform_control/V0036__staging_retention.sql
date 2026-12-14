-- P19. Autorización independiente para un inventario inmutable de staging P22.
CREATE TABLE control.staging_retention_approval (
    approval_id uuid PRIMARY KEY,
    experiment uuid NOT NULL,
    dry_run_id text NOT NULL UNIQUE,
    inventory_sha256 text NOT NULL CHECK (inventory_sha256 ~ '^[a-f0-9]{64}$'),
    actor name NOT NULL DEFAULT session_user,
    issued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    valid_until timestamptz NOT NULL,
    CHECK (valid_until>issued_at AND valid_until<=issued_at+interval '24 hours')
);
CREATE TABLE control.staging_retention_claim (
    approval_id uuid PRIMARY KEY REFERENCES control.staging_retention_approval,
    run_id text NOT NULL UNIQUE,
    inventory jsonb NOT NULL CHECK (jsonb_typeof(inventory)='array' AND jsonb_array_length(inventory) BETWEEN 1 AND 100),
    claimed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON control.staging_retention_approval,control.staging_retention_claim FROM PUBLIC;
GRANT SELECT ON control.staging_retention_approval,control.staging_retention_claim TO ingest;
GRANT INSERT (approval_id,run_id,inventory) ON control.staging_retention_claim TO ingest;

CREATE FUNCTION control.protect_staging_approval() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'INSERT' OR NEW.actor <> session_user THEN
        RAISE EXCEPTION 'Autorización inmutable o actor inválido';
    END IF;
    NEW.issued_at := clock_timestamp();
    RETURN NEW;
END $$;
CREATE TRIGGER protect_staging_approval BEFORE INSERT OR UPDATE OR DELETE
ON control.staging_retention_approval FOR EACH ROW EXECUTE FUNCTION control.protect_staging_approval();

CREATE OR REPLACE VIEW ops_reporting.operations AS
 SELECT process,run_id,
 CASE WHEN results->>'scope'='P22_STAGING' THEN results - 'inventory' - 'approval_id'
      ELSE results END AS results,observed_at FROM control.operation_report;

CREATE FUNCTION control.protect_staging_claim() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'La intención de retención es inmutable';
    END IF;
    NEW.claimed_at := clock_timestamp();
    IF NOT EXISTS (
        SELECT FROM control.staging_retention_approval a
        JOIN control.operation_report r ON r.process='P19' AND r.run_id=a.dry_run_id
        WHERE a.approval_id=NEW.approval_id AND a.actor<>session_user
          AND a.issued_at BETWEEN r.observed_at AND NEW.claimed_at
          AND NEW.claimed_at<a.valid_until AND r.observed_at>NEW.claimed_at-interval '24 hours'
          AND a.inventory_sha256=r.results->>'inventory_sha256'
          AND r.results->>'experiment'=a.experiment::text AND r.results->>'scope'='P22_STAGING'
          AND r.results->'dry_run'='true'::jsonb AND r.results->'inventory'=NEW.inventory
    ) THEN
        RAISE EXCEPTION 'La intención no coincide con una autorización vigente';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER protect_staging_claim BEFORE INSERT OR UPDATE OR DELETE
ON control.staging_retention_claim FOR EACH ROW EXECUTE FUNCTION control.protect_staging_claim();
