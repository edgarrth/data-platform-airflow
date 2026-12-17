GRANT INSERT(alert_id,payload,payload_sha256) ON control.alert_outbox TO ingest;
GRANT SELECT(alert_id) ON control.alert_outbox TO ingest;

GRANT CONNECT ON DATABASE platform_control TO alert_dispatcher,alert_receiver,alert_operator;
GRANT USAGE ON SCHEMA control TO alert_dispatcher,alert_receiver,alert_operator;
GRANT EXECUTE ON FUNCTION control.reconcile_alert_delivery(),control.claim_alert_delivery(),
    control.fail_alert_delivery(uuid,uuid,text) TO alert_dispatcher;
GRANT SELECT ON control.alert_delivery TO alert_receiver;
GRANT EXECUTE ON FUNCTION control.receive_alert_delivery(uuid,bytea,uuid) TO alert_receiver;
GRANT EXECUTE ON FUNCTION control.redrive_alert(uuid,uuid,bigint,text) TO alert_operator;
