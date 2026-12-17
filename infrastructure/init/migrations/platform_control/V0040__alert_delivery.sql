CREATE TABLE control.alert_outbox (
    alert_id uuid PRIMARY KEY REFERENCES control.alert_event(event_id),
    payload jsonb NOT NULL,
    payload_sha256 bytea NOT NULL CHECK(payload_sha256=sha256(convert_to(payload::text,'UTF8'))),
    state text NOT NULL DEFAULT 'PENDING'
        CHECK(state IN ('PENDING','SENDING','DELIVERED','RETRY','DEAD_LETTER')),
    attempts integer NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 5),
    redrive_version bigint NOT NULL DEFAULT 0 CHECK(redrive_version>=0),
    next_retry_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_token uuid,
    lease_until timestamptz,
    delivered_at timestamptz,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(alert_id,payload_sha256),
    CHECK((state='SENDING')=(lease_token IS NOT NULL)),
    CHECK((lease_token IS NULL)=(lease_until IS NULL)),
    CHECK((state='DELIVERED')=(delivered_at IS NOT NULL))
);
CREATE INDEX alert_outbox_waiting ON control.alert_outbox(next_retry_at,alert_id)
    WHERE state IN ('PENDING','RETRY');
CREATE INDEX alert_outbox_leased ON control.alert_outbox(lease_until)
    WHERE state='SENDING';

CREATE TABLE control.alert_delivery (
    alert_id uuid NOT NULL,
    payload_sha256 bytea NOT NULL,
    channel text NOT NULL DEFAULT 'local_webhook' CHECK(channel='local_webhook'),
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(alert_id,channel),
    FOREIGN KEY(alert_id,payload_sha256) REFERENCES control.alert_outbox(alert_id,payload_sha256)
);

CREATE TABLE control.alert_redrive (
    approval_id uuid PRIMARY KEY,
    alert_id uuid NOT NULL REFERENCES control.alert_outbox,
    version bigint NOT NULL,
    actor name NOT NULL,
    reason text NOT NULL CHECK(length(trim(reason)) BETWEEN 10 AND 500),
    approved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(alert_id,version)
);

CREATE FUNCTION control.redrive_alert(target uuid, approval uuid, expected_version bigint, justification text)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE existing control.alert_redrive%ROWTYPE;
DECLARE next_version bigint;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(approval::text,0));
    SELECT * INTO existing FROM control.alert_redrive WHERE approval_id=approval;
    IF FOUND THEN
        IF (existing.alert_id,existing.version,existing.actor,existing.reason)
            IS DISTINCT FROM (target,expected_version+1,session_user,justification) THEN
            RAISE EXCEPTION 'Autorización de alerta reutilizada';
        END IF;
        RETURN existing.version;
    END IF;
    UPDATE control.alert_outbox
       SET redrive_version=redrive_version+1,state='PENDING',attempts=0,
           next_retry_at=clock_timestamp(),last_error=NULL
       WHERE alert_id=target AND state='DEAD_LETTER' AND redrive_version=expected_version
       RETURNING redrive_version INTO next_version;
    IF NOT FOUND THEN RAISE EXCEPTION 'Alerta o versión fuera de la cola de errores'; END IF;
    INSERT INTO control.alert_redrive(approval_id,alert_id,version,actor,reason)
    VALUES(approval,target,next_version,session_user,justification);
    RETURN next_version;
END $$;
REVOKE ALL ON FUNCTION control.redrive_alert(uuid,uuid,bigint,text) FROM PUBLIC;

CREATE FUNCTION control.reconcile_alert_delivery()
RETURNS bigint LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog AS $$
    WITH received AS (
        SELECT o.alert_id,d.received_at FROM control.alert_outbox o
        JOIN control.alert_delivery d USING(alert_id,payload_sha256)
        WHERE o.state<>'DELIVERED' FOR UPDATE OF o SKIP LOCKED
    ), confirmed AS (
        UPDATE control.alert_outbox o SET state='DELIVERED',delivered_at=r.received_at,
            lease_token=NULL,lease_until=NULL,last_error=NULL
        FROM received r WHERE o.alert_id=r.alert_id RETURNING 1
    ) SELECT count(*) FROM confirmed;
$$;

CREATE FUNCTION control.claim_alert_delivery()
RETURNS TABLE(alert_id uuid, payload_sha256 bytea, lease_token uuid)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    WITH expired AS (
        SELECT o.alert_id FROM control.alert_outbox o
        WHERE o.state='SENDING' AND o.lease_until<=statement_timestamp() AND o.attempts=5
          AND NOT EXISTS(SELECT FROM control.alert_delivery d WHERE d.alert_id=o.alert_id)
        FOR UPDATE SKIP LOCKED
    )
    UPDATE control.alert_outbox o SET state='DEAD_LETTER',lease_token=NULL,lease_until=NULL,
        last_error='DELIVERY_UNCONFIRMED'
    FROM expired x WHERE x.alert_id=o.alert_id;

    RETURN QUERY WITH due AS (
        SELECT o.alert_id FROM control.alert_outbox o
        WHERE o.attempts<5 AND (
            (o.state IN ('PENDING','RETRY') AND o.next_retry_at<=statement_timestamp())
            OR (o.state='SENDING' AND o.lease_until<=statement_timestamp())
        )
        AND NOT EXISTS(SELECT FROM control.alert_delivery d WHERE d.alert_id=o.alert_id)
        ORDER BY o.next_retry_at,o.alert_id LIMIT 4 FOR UPDATE SKIP LOCKED
    )
    UPDATE control.alert_outbox o SET state='SENDING',attempts=o.attempts+1,lease_token=gen_random_uuid(),
        lease_until=clock_timestamp()+interval '2 minutes'
    FROM due WHERE due.alert_id=o.alert_id RETURNING o.alert_id,o.payload_sha256,o.lease_token;
END $$;

CREATE FUNCTION control.fail_alert_delivery(target uuid,reservation uuid,failure text)
RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog AS $$
    WITH failed AS (
        UPDATE control.alert_outbox o SET
            state=CASE WHEN attempts=5 OR failure IN ('RECEIVER_HTTP_400','RECEIVER_HTTP_404',
                'RECEIVER_HTTP_409','RECEIVER_HTTP_410','RECEIVER_HTTP_422') THEN 'DEAD_LETTER' ELSE 'RETRY' END,
            lease_token=NULL,lease_until=NULL,last_error=failure,
            next_retry_at=clock_timestamp()+make_interval(secs=>30*(1 << (attempts-1)))
        WHERE o.alert_id=target AND state='SENDING' AND lease_token=reservation
          AND lease_until>clock_timestamp()
          AND NOT EXISTS(SELECT FROM control.alert_delivery d WHERE d.alert_id=o.alert_id)
          AND (failure IN ('RECEIVER_UNAVAILABLE','INVALID_ACK','DELIVERY_UNCONFIRMED')
               OR failure ~ '^RECEIVER_HTTP_[1-5][0-9]{2}$')
        RETURNING 1
    ) SELECT EXISTS(SELECT FROM failed);
$$;
REVOKE ALL ON FUNCTION control.reconcile_alert_delivery(),control.claim_alert_delivery(),
    control.fail_alert_delivery(uuid,uuid,text) FROM PUBLIC;

CREATE FUNCTION control.receive_alert_delivery(target uuid,fingerprint bytea,reservation uuid)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    INSERT INTO control.alert_delivery(alert_id,payload_sha256)
    SELECT o.alert_id,o.payload_sha256 FROM control.alert_outbox o
    WHERE o.alert_id=target AND o.payload_sha256=fingerprint AND o.state='SENDING'
      AND o.lease_token=reservation AND o.lease_until>clock_timestamp()
    FOR UPDATE OF o
    ON CONFLICT(alert_id,channel) DO NOTHING;
    RETURN FOUND OR EXISTS(
        SELECT FROM control.alert_delivery d WHERE d.alert_id=target AND d.payload_sha256=fingerprint
    );
END $$;
REVOKE ALL ON FUNCTION control.receive_alert_delivery(uuid,bytea,uuid) FROM PUBLIC;

CREATE VIEW ops_reporting.alert_delivery_summary AS
SELECT e.event_id,o.state,o.attempts,o.redrive_version,o.next_retry_at,o.delivered_at,o.last_error,
       d.received_at,e.dag_id,e.run_id,e.reason,o.payload->>'severity' AS severity,
       o.payload->>'policy_version' AS policy_version,o.payload->>'policy_sha256' AS policy_sha256
FROM control.alert_event e JOIN control.alert_outbox o ON o.alert_id=e.event_id
LEFT JOIN control.alert_delivery d USING(alert_id);
