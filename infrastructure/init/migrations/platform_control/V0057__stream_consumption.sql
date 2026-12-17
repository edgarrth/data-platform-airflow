CREATE FUNCTION control.silver_stream_windows(target_plan uuid)
RETURNS TABLE(window_id uuid, committed_at timestamptz)
LANGUAGE sql STABLE SET search_path=pg_catalog AS $$
    SELECT w.window_id,c.committed_at FROM control.silver_plan p
    JOIN control.silver_commit c USING(plan_id)
    CROSS JOIN LATERAL jsonb_each(p.inputs->'streams') AS route(name,windows)
    CROSS JOIN LATERAL jsonb_to_recordset(route.windows)
      AS ref(window_id uuid,generation uuid,dataset text)
    JOIN control.stream_window w
      ON (w.window_id,w.generation,w.dataset)=(ref.window_id,ref.generation,ref.dataset)
    JOIN control.transport_outbox o ON o.window_id=w.window_id
    WHERE (target_plan IS NULL OR p.plan_id=target_plan)
      AND w.closed_at IS NOT NULL AND o.quarantined_at IS NULL
      AND (p.dataset,route.name,w.dataset) IN (
        ('references','customers','cdc.pg.source.payments.customers'),
        ('references','merchants','cdc.pg.source.payments.merchants'),
        ('authorizations','authorizations','cdc.pg.source.payments.authorizations'),
        ('payments','payments','payments.events.v1'),
        ('disputes','disputes','cdc.mongo.source_disputes.disputes'),
        ('disputes','investigations','cdc.mongo.source_disputes.investigations')
      );
$$;
REVOKE ALL ON FUNCTION control.silver_stream_windows(uuid) FROM PUBLIC;

CREATE FUNCTION control.mark_silver_stream_consumption() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    UPDATE control.stream_window w SET consumed_at=c.committed_at
    FROM control.silver_stream_windows(NEW.plan_id) c
    WHERE w.window_id=c.window_id AND w.consumed_at IS NULL;
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION control.mark_silver_stream_consumption() FROM PUBLIC;
CREATE TRIGGER mark_silver_stream_consumption AFTER INSERT ON control.silver_commit
FOR EACH ROW EXECUTE FUNCTION control.mark_silver_stream_consumption();

CREATE FUNCTION control.mark_risk_stream_consumption() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    UPDATE control.stream_window w SET consumed_at=NEW.committed_at
    FROM control.transport_outbox o
    WHERE w.window_id=NEW.window_id AND o.window_id=w.window_id
      AND o.dispatched_at IS NOT NULL AND o.quarantined_at IS NULL
      AND w.consumed_at IS NULL AND w.closed_at IS NOT NULL
      AND (w.dataset,NEW.dataset) IN (
        ('risk.predictions.v1','risk_predictions'),('risk.alerts.v1','risk_alerts'),
        ('risk.kpis.provisional.v1','risk_kpis_provisional'),
        ('risk.correlations.v1','risk_correlations'),('risk.velocity.v1','risk_velocity')
      );
    RETURN NEW;
END $$;
REVOKE ALL ON FUNCTION control.mark_risk_stream_consumption() FROM PUBLIC;
CREATE TRIGGER mark_risk_stream_consumption AFTER INSERT ON control.risk_publication
FOR EACH ROW EXECUTE FUNCTION control.mark_risk_stream_consumption();

UPDATE control.stream_window w SET consumed_at=c.committed_at
FROM (
    SELECT window_id,min(committed_at) AS committed_at
    FROM control.silver_stream_windows(NULL) GROUP BY window_id
) c
WHERE w.window_id=c.window_id AND w.consumed_at IS NULL;

UPDATE control.stream_window w SET consumed_at=r.committed_at
FROM control.risk_publication r JOIN control.transport_outbox o USING(window_id)
WHERE w.window_id=r.window_id AND w.closed_at IS NOT NULL AND w.consumed_at IS NULL
  AND o.dispatched_at IS NOT NULL AND o.quarantined_at IS NULL
  AND (w.dataset,r.dataset) IN (
    ('risk.predictions.v1','risk_predictions'),('risk.alerts.v1','risk_alerts'),
    ('risk.kpis.provisional.v1','risk_kpis_provisional'),
    ('risk.correlations.v1','risk_correlations'),('risk.velocity.v1','risk_velocity')
  );
