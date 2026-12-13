CREATE SCHEMA silver_store;
REVOKE ALL ON SCHEMA silver_store FROM PUBLIC;
CREATE TABLE silver_store.projection(
    publication_id uuid NOT NULL REFERENCES ops.publication_ledger,
    dataset text NOT NULL, snapshot_id bigint NOT NULL, entity_key text NOT NULL,
    payload jsonb NOT NULL,
    PRIMARY KEY(publication_id,dataset,entity_key),
    CHECK (NOT payload ? 'beneficiary_account_ref')
);
CREATE INDEX silver_lookup ON silver_store.projection(dataset,snapshot_id);
