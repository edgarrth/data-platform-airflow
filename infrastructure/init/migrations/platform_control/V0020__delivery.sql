ALTER TABLE control.release_delivery DROP CONSTRAINT release_delivery_pkey;
CREATE TABLE control.delivery_registry(
 publication_id uuid NOT NULL,target_id text NOT NULL,
 artifact text NOT NULL,remote_path text NOT NULL UNIQUE,size_bytes bigint NOT NULL CHECK(size_bytes>0),
 checksum bytea NOT NULL CHECK(octet_length(checksum)=32), row_count bigint NOT NULL CHECK(row_count>0),
 state text NOT NULL DEFAULT 'PREPARED' CHECK(state IN ('PREPARED','DELIVERED','CONFLICT')),
 prepared_at timestamptz NOT NULL DEFAULT clock_timestamp(), acknowledged_at timestamptz,
 PRIMARY KEY(publication_id,target_id),
 FOREIGN KEY (publication_id,target_id) REFERENCES control.release_delivery(publication_id,target_id),
 CHECK((state='DELIVERED')=(acknowledged_at IS NOT NULL))
);
CREATE VIEW ops_reporting.deliveries AS
 SELECT r.publication_id,r.target_id,coalesce(d.state,'PENDING') AS state,d.row_count,d.size_bytes,
 r.reconciled_at,d.acknowledged_at FROM control.release_delivery r LEFT JOIN control.delivery_registry d USING(publication_id,target_id);
