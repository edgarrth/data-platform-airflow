CREATE TABLE ops.gold_release(
    release_id uuid PRIMARY KEY, publication_id uuid NOT NULL UNIQUE REFERENCES ops.publication_ledger,
    snapshots jsonb NOT NULL, counts jsonb NOT NULL, status text NOT NULL CHECK(status IN ('STAGED','CERTIFIED')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(), activated_at timestamptz,
    CHECK ((status='CERTIFIED')=(activated_at IS NOT NULL))
);
CREATE TABLE ops.delivery_obligation(
    publication_id uuid NOT NULL REFERENCES ops.publication_ledger, target_id text NOT NULL,
    dataset text NOT NULL, scenario text NOT NULL, window_start date NOT NULL, window_end date NOT NULL,
    revision bigint NOT NULL CHECK(revision>0),contract_version text NOT NULL,
    release_id uuid NOT NULL REFERENCES ops.gold_release,
    PRIMARY KEY(publication_id,target_id), CHECK(window_end>window_start),
    UNIQUE(target_id,scenario,dataset,window_start,window_end,revision)
);
ALTER TABLE gold_store.fct_settlements ADD COLUMN merchant_id text NOT NULL,
    ADD COLUMN included_adjustment_total numeric(18,2) NOT NULL,ADD COLUMN post_adjustment_total numeric(18,2) NOT NULL,
    ADD COLUMN adjustment_total numeric(18,2) NOT NULL,ADD COLUMN net_expected numeric(18,2) NOT NULL,ADD COLUMN net_current numeric(18,2) NOT NULL;
CREATE FUNCTION ops.ensure_gold_partition(version uuid) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    IF NOT EXISTS(SELECT 1 FROM ops.gold_release WHERE release_id=version AND status='STAGED') THEN
        RAISE EXCEPTION 'Se requiere una release en staging';
    END IF;
    EXECUTE format('CREATE TABLE IF NOT EXISTS gold_store.%I PARTITION OF gold_store.fct_settlements FOR VALUES IN (%L)',
        'settlements_'||replace(version::text,'-',''),version::text);
END $$;
REVOKE ALL ON FUNCTION ops.ensure_gold_partition(uuid) FROM PUBLIC;
CREATE TABLE gold_store.projection(
  release_id uuid NOT NULL REFERENCES ops.gold_release,dataset text NOT NULL CHECK(dataset<>'fct_settlements'),
  ordinal bigint NOT NULL, payload jsonb NOT NULL,
  PRIMARY KEY(release_id,dataset,ordinal)
);
CREATE INDEX projection_lookup ON gold_store.projection(dataset,release_id);
