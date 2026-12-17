-- Nunca almacenar payload, identificadores de personas ni mensajes de excepción.
CREATE TABLE control.silver_rejection (
    plan_id uuid NOT NULL REFERENCES control.silver_plan,
    rule_id text NOT NULL CHECK (rule_id ~ '^[A-Z][A-Z0-9_]{1,63}$'),
    record_hash bytea NOT NULL CHECK (octet_length(record_hash)=32),
    source_ref jsonb NOT NULL CHECK (jsonb_typeof(source_ref)='object'),
    rejected_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (plan_id,rule_id,record_hash)
);
CREATE INDEX silver_rejection_time ON control.silver_rejection(rejected_at);
