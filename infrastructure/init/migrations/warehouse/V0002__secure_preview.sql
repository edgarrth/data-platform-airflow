CREATE SCHEMA gold_store;
CREATE SCHEMA secure_preview;
REVOKE ALL ON SCHEMA gold_store, secure_preview FROM PUBLIC;

-- El padre sólo declara el contrato. Cada release tiene una partición física de Gold.
CREATE TABLE gold_store.fct_settlements (
    gold_release_id text NOT NULL,
    settlement_id text NOT NULL,
    transaction_id text NOT NULL,
    business_date date NOT NULL,
    currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    gross_amount numeric(18,2) NOT NULL,
    fee numeric(18,2) NOT NULL,
    net_amount numeric(18,2) NOT NULL,
    beneficiary_account_ciphertext bytea NOT NULL CHECK (octet_length(beneficiary_account_ciphertext) > 0),
    beneficiary_account_masked text NOT NULL CHECK (beneficiary_account_masked = 'SYN-ACCT-********'),
    crypto_record_version text NOT NULL,
    crypto_profile_version text NOT NULL,
    crypto_contract_version text NOT NULL,
    crypto_keyset_ref text NOT NULL CHECK (crypto_keyset_ref = 'settlements_field'),
    crypto_keyset_version text NOT NULL CHECK (crypto_keyset_version ~ '^v[0-9]{4}$'),
    PRIMARY KEY (gold_release_id, settlement_id)
) PARTITION BY LIST (gold_release_id);

ALTER TABLE ops.publication_ledger ADD UNIQUE (publication_id, release_id);
CREATE TABLE ops.semantic_release_ledger (
    semantic_release_id text PRIMARY KEY,
    gold_release_id text NOT NULL,
    publication_id uuid NOT NULL,
    model_version text NOT NULL,
    ddl_sha256 bytea NOT NULL CHECK (octet_length(ddl_sha256) = 32),
    contract_sha256 bytea NOT NULL CHECK (octet_length(contract_sha256) = 32),
    manifest_uri text NOT NULL,
    manifest_sha256 bytea NOT NULL CHECK (octet_length(manifest_sha256) = 32),
    status text NOT NULL CHECK (status IN ('CANDIDATE','CERTIFIED','REJECTED')),
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (publication_id, gold_release_id)
        REFERENCES ops.publication_ledger(publication_id, release_id)
);

CREATE TABLE ops.active_semantic_release (
    model text PRIMARY KEY,
    semantic_release_id text NOT NULL REFERENCES ops.semantic_release_ledger
);

-- El publicador debe adquirir el mismo lock antes de tocar DDL o cambiar el puntero.
CREATE FUNCTION ops.lock_semantic_publication() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('edep.semantic.release', 0));
    RETURN NULL;
END
$$;
CREATE TRIGGER serialize_activation BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
    ON ops.active_semantic_release FOR EACH STATEMENT
    EXECUTE FUNCTION ops.lock_semantic_publication();

CREATE VIEW secure_preview.settlements_current WITH (security_barrier = true) AS
SELECT s.semantic_release_id AS release_id, s.committed_at, g.settlement_id,
       g.business_date, g.currency, g.gross_amount, g.fee, g.net_amount,
       g.beneficiary_account_masked, g.beneficiary_account_ciphertext,
       g.crypto_record_version, g.crypto_profile_version, g.crypto_contract_version,
       g.crypto_keyset_ref, g.crypto_keyset_version
FROM ops.active_semantic_release AS a
JOIN ops.semantic_release_ledger AS s USING (semantic_release_id)
JOIN gold_store.fct_settlements AS g USING (gold_release_id)
WHERE a.model = 'payments' AND s.status = 'CERTIFIED';

REVOKE ALL ON DATABASE warehouse FROM PUBLIC;
REVOKE ALL ON secure_preview.settlements_current FROM PUBLIC;
GRANT CONNECT ON DATABASE warehouse TO preview_reader;
GRANT USAGE ON SCHEMA secure_preview TO preview_reader;
GRANT SELECT ON secure_preview.settlements_current TO preview_reader;
