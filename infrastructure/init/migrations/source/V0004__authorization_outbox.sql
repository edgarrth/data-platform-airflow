-- Eventos del simulador. La publicación de Debezium sólo incluye las tablas de origen.
CREATE TABLE payments.authorization_outbox (
    event_id text PRIMARY KEY,
    seed_id text NOT NULL,
    authorization_id text NOT NULL REFERENCES payments.authorizations,
    source_version bigint NOT NULL CHECK(source_version>0),
    payload jsonb NOT NULL CHECK(jsonb_typeof(payload)='object' AND
        payload ?& ARRAY['authorization_id','source_version','event_id','event_time','schema_version']
        AND payload->>'authorization_id'=authorization_id AND payload->>'event_id'=event_id
        AND (payload->>'source_version')::bigint=source_version),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    sent_at timestamptz,
    UNIQUE (authorization_id,source_version)
);
CREATE INDEX authorization_outbox_pending ON payments.authorization_outbox(seed_id,event_id) WHERE sent_at IS NULL;
