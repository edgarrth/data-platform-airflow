ALTER TABLE control.financial_reconciliation
    ADD COLUMN emitted_at timestamptz,
    ADD CONSTRAINT financial_reconciliation_emitted_pass
        CHECK (emitted_at IS NULL OR outcome='PASS');

CREATE FUNCTION control.protect_reconciliation_emission() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.emitted_at IS NOT NULL AND NEW.emitted_at IS DISTINCT FROM OLD.emitted_at THEN
        RAISE EXCEPTION 'El acuse de conciliación es inmutable';
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER protect_reconciliation_emission
    BEFORE UPDATE OF emitted_at ON control.financial_reconciliation
    FOR EACH ROW EXECUTE FUNCTION control.protect_reconciliation_emission();

CREATE INDEX gold_candidate_built_reconciliation ON control.gold_candidate(reconciliation_id)
    WHERE built_at IS NOT NULL;
