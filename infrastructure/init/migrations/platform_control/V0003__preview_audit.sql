CREATE TABLE control.secure_preview_audit (
    request_id uuid PRIMARY KEY,
    principal text NOT NULL CHECK (length(principal) BETWEEN 1 AND 128),
    role_name text NOT NULL CHECK (role_name IN ('preview_masked','preview_reveal')),
    purpose_code text NOT NULL CHECK (purpose_code ~ '^[A-Z0-9_]{1,40}$'),
    settlement_id text,
    release_id text,
    decision text NOT NULL CHECK (decision IN ('ALLOW','DENY')),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    code text NOT NULL CHECK (code ~ '^[A-Z0-9_]{1,40}$'),
    CHECK (decision = 'DENY' OR
        (role_name = 'preview_reveal' AND settlement_id IS NOT NULL AND release_id IS NOT NULL))
);

REVOKE ALL ON DATABASE platform_control FROM PUBLIC;
GRANT CONNECT ON DATABASE platform_control TO preview_audit_writer;
GRANT USAGE ON SCHEMA control TO preview_audit_writer;
GRANT INSERT (request_id, principal, role_name, purpose_code, settlement_id, release_id, decision, code)
    ON control.secure_preview_audit TO preview_audit_writer;
