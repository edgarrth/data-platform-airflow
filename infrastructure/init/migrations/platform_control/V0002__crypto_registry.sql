CREATE TABLE control.crypto_project (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    project_id uuid NOT NULL UNIQUE,
    bootstrap_state text NOT NULL CHECK (bootstrap_state IN ('INITIALIZING', 'READY')),
    generation integer NOT NULL CHECK (generation BETWEEN 1 AND 9999),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE control.crypto_key_registry (
    project_id uuid NOT NULL REFERENCES control.crypto_project(project_id),
    alias text NOT NULL,
    version text NOT NULL CHECK (version ~ '^v[0-9]{4}$' AND version <> 'v0000'),
    purpose text NOT NULL CHECK (purpose IN ('raw','field')),
    sha256 bytea NOT NULL UNIQUE CHECK (octet_length(sha256) = 32),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    status text NOT NULL CHECK (status IN ('ACTIVE','HISTORICAL')),
    PRIMARY KEY (alias, version),
    CHECK (alias = 'settlements_' || purpose)
);

CREATE UNIQUE INDEX one_active_key_per_alias ON control.crypto_key_registry(alias)
    WHERE status = 'ACTIVE';

CREATE TABLE control.crypto_key_retention (
    alias text NOT NULL,
    version text NOT NULL,
    reference_type text NOT NULL CHECK (reference_type IN
        ('MANIFEST','SNAPSHOT','QUARANTINE','BACKUP','RELEASE')),
    reference_id text NOT NULL CHECK (length(reference_id) > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (alias, version, reference_type, reference_id),
    FOREIGN KEY (alias, version) REFERENCES control.crypto_key_registry
);

CREATE TABLE control.crypto_operation (
    operation_id uuid PRIMARY KEY,
    case_id text NOT NULL CHECK (case_id = 'CRY-SFTP-01'),
    actor text NOT NULL,
    batch_id uuid REFERENCES control.data_batch,
    capture_id uuid,
    release_id text,
    operation text NOT NULL,
    profile_version text NOT NULL,
    alias text NOT NULL,
    version text NOT NULL,
    started_at timestamptz NOT NULL,
    finished_at timestamptz NOT NULL CHECK (finished_at >= started_at),
    result text NOT NULL CHECK (result IN ('SUCCESS','FAIL')),
    code text NOT NULL,
    evidence_ref text,
    FOREIGN KEY (alias, version) REFERENCES control.crypto_key_registry
);
