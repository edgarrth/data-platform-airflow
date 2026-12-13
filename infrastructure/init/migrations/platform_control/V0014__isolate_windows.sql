ALTER TABLE control.transport_outbox ADD COLUMN quarantined_at timestamptz,
  ADD COLUMN failure_reason text, ADD CHECK ((failure_reason IS NULL)=(quarantined_at IS NULL)),
  ADD CHECK (quarantined_at IS NULL OR dispatched_at IS NULL);
CREATE TABLE control.transport_claim_history(
    window_id uuid NOT NULL REFERENCES control.stream_window,
    claimed_at timestamptz NOT NULL, owner text NOT NULL, previous_owner text,
    PRIMARY KEY(window_id,claimed_at)
);
CREATE FUNCTION control.record_claim() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO control.transport_claim_history(window_id,claimed_at,owner,previous_owner)
    VALUES (NEW.window_id,NEW.claimed_at,NEW.owner,OLD.owner);
    RETURN NEW;
END $$;
CREATE TRIGGER audit_claim AFTER UPDATE OF claimed_at ON control.transport_outbox
    FOR EACH ROW WHEN (NEW.claimed_at IS NOT NULL) EXECUTE FUNCTION control.record_claim();
CREATE FUNCTION control.protect_closed_window() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.closed_at IS NOT NULL AND
       (to_jsonb(NEW)-'notified_at'-'consumed_at') IS DISTINCT FROM (to_jsonb(OLD)-'notified_at'-'consumed_at') THEN
        RAISE EXCEPTION 'La ventana de transporte está cerrada';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER freeze_closed_window BEFORE UPDATE ON control.stream_window
    FOR EACH ROW EXECUTE FUNCTION control.protect_closed_window();
CREATE VIEW ops_reporting.transport_incidents AS
 SELECT w.dataset,o.quarantined_at,o.failure_reason FROM control.transport_outbox o JOIN control.stream_window w USING(window_id)
 WHERE o.quarantined_at IS NOT NULL;
