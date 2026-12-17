-- El instante de negocio puede diferir del instante de captura del trigger mark_change.
ALTER TABLE payments.customers ADD COLUMN effective_at timestamptz,
    ADD COLUMN monthly_income numeric(18,2)
        CHECK (monthly_income >= 0 AND monthly_income <> 'NaN'::numeric);
ALTER TABLE payments.cards ADD COLUMN effective_at timestamptz;
ALTER TABLE payments.terminals ADD COLUMN effective_at timestamptz;
ALTER TABLE payments.merchants ADD COLUMN effective_at timestamptz;
COMMENT ON COLUMN payments.customers.monthly_income IS
    'Ingreso regular mensual sintético en PEN, sin desembolsos de crédito. NULL indica dato desconocido.';

CREATE FUNCTION payments.reference_effective_time() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.effective_at IS NULL OR (TG_OP='UPDATE' AND NEW.effective_at IS NOT DISTINCT FROM OLD.effective_at) THEN
        NEW.effective_at=NEW.updated_at;
    END IF;
    RETURN NEW;
END $$;
-- PostgreSQL ejecuta mark_change antes que reference_effective_time.
CREATE TRIGGER reference_effective_time BEFORE INSERT OR UPDATE ON payments.customers
    FOR EACH ROW EXECUTE FUNCTION payments.reference_effective_time();
CREATE TRIGGER reference_effective_time BEFORE INSERT OR UPDATE ON payments.cards
    FOR EACH ROW EXECUTE FUNCTION payments.reference_effective_time();
CREATE TRIGGER reference_effective_time BEFORE INSERT OR UPDATE ON payments.terminals
    FOR EACH ROW EXECUTE FUNCTION payments.reference_effective_time();
CREATE TRIGGER reference_effective_time BEFORE INSERT OR UPDATE ON payments.merchants
    FOR EACH ROW EXECUTE FUNCTION payments.reference_effective_time();
