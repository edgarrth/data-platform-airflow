CREATE TABLE payments.credit_exposure_history(
 source_id text PRIMARY KEY, customer_id text NOT NULL REFERENCES payments.customers,
 t0 date NOT NULL, observation jsonb NOT NULL, UNIQUE(customer_id,t0)
);
CREATE TABLE payments.credit_installments(
 source_id text PRIMARY KEY REFERENCES payments.credit_exposure_history, outcome jsonb NOT NULL
);
CREATE TABLE payments.merchant_obligations(
 source_id text PRIMARY KEY,merchant_id text NOT NULL REFERENCES payments.merchants,
 t0 date NOT NULL, observation jsonb NOT NULL, outcome jsonb NOT NULL,UNIQUE(merchant_id,t0)
);
CREATE TABLE payments.risk_seed(
 seed_id text PRIMARY KEY,counts jsonb NOT NULL,committed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
