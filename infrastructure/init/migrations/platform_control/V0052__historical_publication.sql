CREATE TABLE control.historical_publication_approval (
    request_id uuid PRIMARY KEY,
    dataset text NOT NULL CHECK (dataset IN ('authorizations','merchants')),
    interval_start timestamptz NOT NULL,
    interval_end timestamptz NOT NULL CHECK (interval_end > interval_start
        AND interval_end <= interval_start + interval '31 days'),
    previous_gold uuid NOT NULL,
    bronze_cut bytea NOT NULL CHECK (octet_length(bronze_cut)=32),
    merchant_window uuid REFERENCES control.stream_window,
    actor name NOT NULL DEFAULT session_user,
    issued_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    valid_until timestamptz NOT NULL,
    CHECK (valid_until > issued_at AND valid_until <= issued_at + interval '24 hours'),
    CHECK ((dataset='merchants') = (merchant_window IS NOT NULL))
);
CREATE TABLE control.historical_publication_run (
    request_id uuid PRIMARY KEY REFERENCES control.historical_publication_approval,
    run_id text NOT NULL UNIQUE,
    inputs jsonb NOT NULL CHECK(jsonb_typeof(inputs)='object'),
    started_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE FUNCTION control.guard_historical_publication() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'La autorización y la ejecución histórica son inmutables';
    END IF;
    IF TG_TABLE_NAME='historical_publication_approval' THEN
        IF NEW.actor<>session_user THEN
            RAISE EXCEPTION 'Actor de aprobación incompatible';
        END IF;
        NEW.issued_at := clock_timestamp();
    ELSE
        NEW.started_at := clock_timestamp();
        IF NOT EXISTS (SELECT FROM control.historical_publication_approval
            WHERE request_id=NEW.request_id AND actor<>session_user
            AND issued_at<=NEW.started_at AND valid_until>NEW.started_at) THEN
            RAISE EXCEPTION 'Se requiere una aprobación histórica independiente y vigente';
        END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER protect_historical_approval BEFORE INSERT OR UPDATE OR DELETE
ON control.historical_publication_approval FOR EACH ROW EXECUTE FUNCTION control.guard_historical_publication();
CREATE TRIGGER protect_historical_run BEFORE INSERT OR UPDATE OR DELETE
ON control.historical_publication_run FOR EACH ROW EXECUTE FUNCTION control.guard_historical_publication();
GRANT SELECT ON control.historical_publication_approval,control.historical_publication_run TO ingest;
GRANT INSERT(request_id,run_id,inputs) ON control.historical_publication_run TO ingest;

CREATE FUNCTION control.guard_replay_input() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'INSERT' OR NEW.approved_by <> session_user OR session_user = 'ingest' THEN
        RAISE EXCEPTION 'La referencia histórica es inmutable y requiere aprobación independiente';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER protect_replay_input BEFORE INSERT OR UPDATE OR DELETE
ON control.replay_input FOR EACH ROW EXECUTE FUNCTION control.guard_replay_input();
ALTER TABLE control.replay_input ALTER COLUMN approved_by SET DEFAULT session_user;
