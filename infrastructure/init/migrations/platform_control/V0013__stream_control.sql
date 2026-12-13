CREATE TABLE control.transport_outbox (
    window_id uuid PRIMARY KEY REFERENCES control.stream_window,
    event_type text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    sent_at timestamptz,
    attempts integer NOT NULL DEFAULT 0 CHECK(attempts>=0),
    owner text,
    claimed_at timestamptz,
    dispatched_at timestamptz
);
CREATE FUNCTION control.announce_closed_window() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO control.transport_outbox(window_id,event_type)
    VALUES (NEW.window_id, CASE
      WHEN NEW.dataset LIKE 'cdc.%' THEN 'bronze_cdc_committed'
      WHEN NEW.dataset LIKE 'risk.%' THEN 'bronze_risk_committed'
      ELSE 'bronze_payments_committed' END);
    RETURN NEW;
END $$;
CREATE TRIGGER publish_window AFTER UPDATE OF closed_at ON control.stream_window
    FOR EACH ROW WHEN (OLD.closed_at IS NULL AND NEW.closed_at IS NOT NULL)
    EXECUTE FUNCTION control.announce_closed_window();
INSERT INTO control.transport_outbox(window_id,event_type)
SELECT window_id,CASE WHEN dataset LIKE 'cdc.%' THEN 'bronze_cdc_committed'
      WHEN dataset LIKE 'risk.%' THEN 'bronze_risk_committed'
      ELSE 'bronze_payments_committed' END
FROM control.stream_window WHERE closed_at IS NOT NULL AND consumed_at IS NULL;
CREATE TABLE control.engine_heartbeat(
    engine text PRIMARY KEY, generation uuid NOT NULL,
    last_seen timestamptz NOT NULL DEFAULT clock_timestamp(),
    details jsonb NOT NULL
);
CREATE TABLE control.component_observation(
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, component text NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT clock_timestamp(), healthy boolean NOT NULL, details jsonb NOT NULL
);
CREATE TABLE control.cdc_change(
    topic text NOT NULL, identity_sha256 bytea NOT NULL CHECK(octet_length(identity_sha256)=32),
    generation uuid NOT NULL, partition_id integer NOT NULL, kafka_offset bigint NOT NULL,
    operation text NOT NULL CHECK(operation IN ('r','c','u','d','tombstone')),
    business_key_sha256 bytea NOT NULL,
    PRIMARY KEY(topic,identity_sha256),
    FOREIGN KEY(generation,topic,partition_id,kafka_offset) REFERENCES control.stream_delivery
);
CREATE TABLE control.cdc_validation(
    window_id uuid PRIMARY KEY REFERENCES control.stream_window,
    validated_at timestamptz NOT NULL DEFAULT clock_timestamp(), run_id text NOT NULL,
    accepted bigint NOT NULL CHECK(accepted>=0), duplicates bigint NOT NULL CHECK(duplicates>=0),
    comparison text NOT NULL CHECK(comparison IN ('MATCH','PENDING_CUT'))
);
CREATE VIEW ops_reporting.components AS SELECT component,observed_at,healthy FROM control.component_observation;
