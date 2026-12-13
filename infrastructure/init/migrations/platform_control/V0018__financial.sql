CREATE TABLE control.financial_reconciliation(
    reconciliation_id uuid PRIMARY KEY, payments uuid NOT NULL REFERENCES control.silver_commit,
    settlements uuid NOT NULL REFERENCES control.silver_commit, results jsonb NOT NULL,
    outcome text NOT NULL CHECK(outcome IN ('PASS','FAIL')), observed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(payments,settlements)
);
CREATE TABLE control.gold_candidate(
    release_id uuid PRIMARY KEY, reconciliation_id uuid NOT NULL REFERENCES control.financial_reconciliation,
    silver jsonb NOT NULL, input_hash bytea NOT NULL UNIQUE CHECK(octet_length(input_hash)=32),
    snapshots jsonb, counts jsonb, verification jsonb, built_at timestamptz,
    CHECK((snapshots IS NULL)=(built_at IS NULL))
);
CREATE VIEW ops_reporting.reconciliation AS SELECT outcome,observed_at,results FROM control.financial_reconciliation;
