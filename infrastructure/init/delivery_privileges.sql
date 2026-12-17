-- Permisos aplicados en platform_control después de la migración.
GRANT SELECT,INSERT,UPDATE(state,acknowledged_at) ON control.delivery_registry TO ingest;
GRANT CONNECT ON DATABASE platform_control TO delivery_operator;
GRANT USAGE ON SCHEMA control TO delivery_operator;
GRANT SELECT(publication_id,target_id,state,fencing_token,checksum) ON control.delivery_registry TO delivery_operator;
GRANT EXECUTE ON FUNCTION control.authorize_delivery_retransmission(uuid,text,bigint,text,bytea) TO delivery_operator;
