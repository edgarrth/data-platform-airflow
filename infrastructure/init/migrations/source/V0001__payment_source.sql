CREATE SCHEMA payments;
REVOKE ALL ON SCHEMA payments FROM PUBLIC;

CREATE TABLE payments.customers (
    customer_id text PRIMARY KEY CHECK(customer_id<>''),
    segment text NOT NULL,
    country text NOT NULL CHECK(country ~ '^[A-Z]{2}$')
);
CREATE TABLE payments.cards (
    card_id text PRIMARY KEY CHECK(card_id ~ '^tok_[a-zA-Z0-9_-]+$'),
    customer_id text NOT NULL REFERENCES payments.customers,
    product text NOT NULL,
    status text NOT NULL
);
CREATE TABLE payments.merchants (
    merchant_id text PRIMARY KEY CHECK(merchant_id<>''),
    name_synthetic text NOT NULL,
    mcc text NOT NULL CHECK(mcc ~ '^[0-9]{4}$'),
    status text NOT NULL
);
CREATE TABLE payments.terminals (
    terminal_id text PRIMARY KEY CHECK(terminal_id<>''),
    merchant_id text NOT NULL REFERENCES payments.merchants,
    location_code text NOT NULL
);
CREATE TABLE payments.authorizations (
    authorization_id text PRIMARY KEY CHECK(authorization_id<>''),
    card_id text NOT NULL REFERENCES payments.cards,
    merchant_id text NOT NULL REFERENCES payments.merchants,
    amount numeric(18,2) NOT NULL CHECK(amount>0 AND amount<>'NaN'),
    currency text NOT NULL CHECK(currency IN ('PEN','USD')),
    status text NOT NULL,
    occurred_at timestamptz NOT NULL
);

CREATE FUNCTION payments.mark_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        NEW.created_at=clock_timestamp();
        NEW.updated_at=NEW.created_at;
        NEW.source_version=1;
    ELSE
        IF to_jsonb(NEW)->>TG_ARGV[0] IS DISTINCT FROM to_jsonb(OLD)->>TG_ARGV[0] THEN
            RAISE EXCEPTION 'La clave de origen no se puede modificar';
        END IF;
        NEW.created_at=OLD.created_at;
        NEW.updated_at=greatest(clock_timestamp(),OLD.updated_at+interval '1 microsecond');
        NEW.source_version=OLD.source_version+1;
    END IF;
    RETURN NEW;
END $$;

DO $$
DECLARE
    entity record;
BEGIN
    FOR entity IN SELECT * FROM (VALUES
        ('customers','customer_id'),('cards','card_id'),('merchants','merchant_id'),
        ('terminals','terminal_id'),('authorizations','authorization_id')
    ) AS entities(relation,pk) LOOP
        EXECUTE format('ALTER TABLE payments.%I ADD created_at timestamptz NOT NULL,
            ADD updated_at timestamptz NOT NULL, ADD source_version bigint NOT NULL CHECK(source_version>0),
            ADD deleted_at timestamptz',entity.relation);
        EXECUTE format('CREATE TRIGGER mark_change BEFORE INSERT OR UPDATE ON payments.%I
            FOR EACH ROW EXECUTE FUNCTION payments.mark_change(%L)',entity.relation,entity.pk);
        EXECUTE format('CREATE INDEX ON payments.%I(updated_at,%I)',entity.relation,entity.pk);
    END LOOP;
END $$;
