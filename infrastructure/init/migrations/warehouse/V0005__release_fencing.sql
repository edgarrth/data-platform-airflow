ALTER TABLE ops.gold_release DROP CONSTRAINT gold_release_publication_id_fkey;
ALTER TABLE ops.gold_release ADD COLUMN checksum bytea CHECK(octet_length(checksum)=32);
UPDATE ops.gold_release r SET checksum=p.checksum FROM ops.publication_ledger p WHERE r.publication_id=p.publication_id;
ALTER TABLE ops.gold_release ALTER COLUMN checksum SET NOT NULL;
CREATE FUNCTION ops.only_staged_gold() RETURNS trigger LANGUAGE plpgsql
SET search_path=pg_catalog AS $$
DECLARE release_key uuid;
BEGIN
    IF TG_TABLE_NAME='projection' THEN
        release_key=NEW.release_id;
    ELSE
        release_key=NEW.gold_release_id::uuid;
    END IF;
    IF NOT EXISTS(SELECT 1 FROM ops.gold_release WHERE release_id=release_key AND status='STAGED' FOR SHARE) THEN
        RAISE EXCEPTION 'La proyección ya no acepta escrituras';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER gold_stage BEFORE INSERT ON gold_store.projection FOR EACH ROW EXECUTE FUNCTION ops.only_staged_gold();
CREATE TRIGGER settlement_stage BEFORE INSERT ON gold_store.fct_settlements FOR EACH ROW
    EXECUTE FUNCTION ops.only_staged_gold();
