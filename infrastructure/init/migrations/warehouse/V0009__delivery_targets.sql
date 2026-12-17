-- D-67 y D-71. Los receptores se habilitan de forma explícita por serie.
CREATE TABLE ops.delivery_target (
    target_id text NOT NULL CHECK(target_id ~ '^[a-z][a-z0-9_]{0,31}$'),
    scenario text NOT NULL CHECK(scenario ~ '^[a-z0-9_-]{1,48}$'),
    dataset text NOT NULL CHECK(dataset='settlements'),
    contract_version text NOT NULL CHECK(contract_version='1'),
    enabled boolean NOT NULL DEFAULT false,
    PRIMARY KEY (target_id,scenario,dataset)
);
REVOKE ALL ON ops.delivery_target FROM PUBLIC;
INSERT INTO ops.delivery_target(target_id,scenario,dataset,contract_version,enabled)
VALUES('sftp_out','baseline','settlements','1',true);
