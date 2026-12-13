CREATE TABLE control.silver_plan(
    plan_id uuid PRIMARY KEY, dataset text NOT NULL,
    revision bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    inputs jsonb NOT NULL, input_hash bytea NOT NULL CHECK(octet_length(input_hash)=32),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(dataset,input_hash)
);
CREATE TABLE control.silver_commit(
    plan_id uuid PRIMARY KEY REFERENCES control.silver_plan,
    snapshots jsonb NOT NULL, counts jsonb NOT NULL,
    checksum bytea NOT NULL CHECK(octet_length(checksum)=32),
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    emitted_at timestamptz
);
CREATE VIEW ops_reporting.silver AS SELECT p.dataset,p.revision,c.counts,c.committed_at
  FROM control.silver_plan p JOIN control.silver_commit c USING(plan_id);
