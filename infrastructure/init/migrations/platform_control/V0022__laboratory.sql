CREATE TABLE control.lab_experiment(
 experiment uuid NOT NULL,
 process text NOT NULL CHECK(process IN ('P13','P21','P22','P23','P24','P25')),
 input_ref jsonb NOT NULL, result jsonb NOT NULL,sha256 bytea NOT NULL CHECK(octet_length(sha256)=32),
 finished_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(experiment,process)
);
CREATE VIEW ops_reporting.experiments AS
 SELECT experiment,process,result,finished_at FROM control.lab_experiment;
CREATE TABLE control.operation_report(
 process text NOT NULL,run_id text NOT NULL,results jsonb NOT NULL,
 observed_at timestamptz NOT NULL DEFAULT clock_timestamp(), PRIMARY KEY(process,run_id)
);
CREATE VIEW ops_reporting.operations AS SELECT * FROM control.operation_report;
