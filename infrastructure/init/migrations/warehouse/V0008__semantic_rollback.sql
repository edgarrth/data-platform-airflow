CREATE TABLE ops.semantic_rollback (
    run_id text PRIMARY KEY,
    source_release_id text NOT NULL REFERENCES ops.semantic_release_ledger,
    target_release_id text NOT NULL REFERENCES ops.semantic_release_ledger,
    reason text NOT NULL CHECK(length(trim(reason)) BETWEEN 12 AND 240),
    actor name NOT NULL DEFAULT session_user,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK(source_release_id<>target_release_id)
);
