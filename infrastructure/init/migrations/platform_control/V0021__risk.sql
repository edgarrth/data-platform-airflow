CREATE TABLE control.risk_publication(
 window_id uuid PRIMARY KEY REFERENCES control.stream_window,owner text NOT NULL CHECK(owner IN ('F02','M07')),
 dataset text NOT NULL,snapshot_id bigint NOT NULL,gold_snapshot_id bigint,
 input_count integer NOT NULL,output_count integer NOT NULL CHECK(output_count BETWEEN 1 AND input_count),
 checksum bytea NOT NULL CHECK(octet_length(checksum)=32), committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 emitted_at timestamptz,
 CHECK((owner='M07')=(dataset='risk_predictions')),CHECK((owner='M07')=(gold_snapshot_id IS NOT NULL))
);
CREATE VIEW ops_reporting.risk_publications AS
 SELECT owner,dataset,window_id,snapshot_id,input_count,output_count,committed_at,emitted_at FROM control.risk_publication;
