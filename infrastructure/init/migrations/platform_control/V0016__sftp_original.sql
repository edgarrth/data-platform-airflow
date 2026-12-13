ALTER TABLE control.sftp_pending
    ALTER COLUMN keyset_version DROP NOT NULL,
    DROP CONSTRAINT sftp_pending_object_bytes_check,
    ADD CHECK (object_bytes>=0 AND (object_bytes>0 OR object_uri LIKE 's3://bronze/payments/fees/%')),
    ADD CHECK ((keyset_version IS NOT NULL AND object_uri LIKE 's3://bronze/payments/settlements/%')
       OR (keyset_version IS NULL AND original_sha256=object_sha256 AND
          (object_uri LIKE 's3://bronze/payments/fees/%' OR object_uri LIKE 's3://bronze/payments/adjustments/%')));
