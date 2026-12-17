-- D-71. Conserva la evidencia del conflicto y deja obsoleto el intento anterior.
ALTER TABLE control.delivery_registry
    ADD COLUMN fencing_token bigint NOT NULL DEFAULT 0 CHECK (fencing_token >= 0);

CREATE TABLE control.delivery_retransmission (
    publication_id uuid NOT NULL,
    target_id text NOT NULL,
    fencing_token bigint NOT NULL CHECK (fencing_token > 0),
    previous_path text NOT NULL,
    authorized_path text NOT NULL UNIQUE,
    evidence_sha256 bytea NOT NULL CHECK (octet_length(evidence_sha256) = 32),
    reason text NOT NULL CHECK (char_length(btrim(reason)) BETWEEN 12 AND 300),
    actor name NOT NULL,
    authorized_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (publication_id,target_id,fencing_token),
    FOREIGN KEY (publication_id,target_id) REFERENCES control.delivery_registry,
    CHECK (previous_path <> authorized_path)
);
REVOKE ALL ON control.delivery_retransmission FROM PUBLIC;

CREATE FUNCTION control.authorize_delivery_retransmission(
    publication uuid, receiver text, expected_fence bigint, explanation text, evidence_hash bytea
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE
    previous control.delivery_registry%ROWTYPE;
    next_path text;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('edep.delivery',0));
    SELECT * INTO previous FROM control.delivery_registry
      WHERE publication_id=publication AND target_id=receiver FOR UPDATE;
    IF NOT FOUND OR previous.state <> 'CONFLICT'
        OR previous.fencing_token IS DISTINCT FROM expected_fence
        OR previous.remote_path !~ '^/outbound/([a-z][a-z0-9_]{0,31}/)?[a-z0-9_-]+\.csv\.gz$' THEN
        RAISE EXCEPTION 'Se requiere la versión vigente de una entrega en conflicto';
    END IF;
    next_path := regexp_replace(previous.remote_path,'(_retransmission_[0-9]+)?\.csv\.gz$','')
        || '_retransmission_' || (expected_fence+1)::text || '.csv.gz';
    INSERT INTO control.delivery_retransmission(
        publication_id,target_id,fencing_token,previous_path,authorized_path,evidence_sha256,reason,actor
    ) VALUES (
        publication,receiver,expected_fence+1,previous.remote_path,next_path,evidence_hash,explanation,session_user
    );
    UPDATE control.delivery_registry
       SET state='PREPARED',remote_path=next_path,fencing_token=expected_fence+1
       WHERE publication_id=publication AND target_id=receiver;
    RETURN expected_fence+1;
END $$;
REVOKE ALL ON FUNCTION control.authorize_delivery_retransmission(uuid,text,bigint,text,bytea) FROM PUBLIC;

CREATE FUNCTION control.guard_delivery_transition() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.state <> 'PREPARED' OR NEW.fencing_token <> 0 THEN
            RAISE EXCEPTION 'Se requiere una entrega preparada inicial' USING ERRCODE='23514';
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP='DELETE' OR ROW(OLD.publication_id,OLD.target_id,OLD.artifact,OLD.size_bytes,OLD.checksum,OLD.row_count,OLD.prepared_at)
        IS DISTINCT FROM ROW(NEW.publication_id,NEW.target_id,NEW.artifact,NEW.size_bytes,NEW.checksum,NEW.row_count,NEW.prepared_at) THEN
        RAISE EXCEPTION 'La identidad de una entrega es inmutable' USING ERRCODE='23514';
    END IF;
    IF OLD.state='CONFLICT' AND NEW.state='PREPARED' AND NEW.fencing_token=OLD.fencing_token+1
        AND EXISTS (
            SELECT FROM control.delivery_retransmission a
            WHERE (a.publication_id,a.target_id,a.fencing_token)=(NEW.publication_id,NEW.target_id,NEW.fencing_token)
              AND a.previous_path=OLD.remote_path AND a.authorized_path=NEW.remote_path
        ) THEN
        RETURN NEW;
    END IF;
    IF OLD.state='PREPARED' AND NEW.state IN ('CONFLICT','DELIVERED')
        AND NEW.fencing_token=OLD.fencing_token AND NEW.remote_path=OLD.remote_path THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'Transición de entrega no autorizada' USING ERRCODE='23514';
END $$;
REVOKE ALL ON FUNCTION control.guard_delivery_transition() FROM PUBLIC;
CREATE TRIGGER guard_delivery_transition BEFORE INSERT OR UPDATE OR DELETE
ON control.delivery_registry FOR EACH ROW EXECUTE FUNCTION control.guard_delivery_transition();

CREATE FUNCTION control.freeze_delivery_retransmission() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    RAISE EXCEPTION 'La autorización de retransmisión es inmutable' USING ERRCODE='23514';
END $$;
CREATE TRIGGER freeze_delivery_retransmission BEFORE UPDATE OR DELETE
ON control.delivery_retransmission FOR EACH ROW EXECUTE FUNCTION control.freeze_delivery_retransmission();
