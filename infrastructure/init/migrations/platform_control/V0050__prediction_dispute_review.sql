CREATE VIEW ops_reporting.prediction_disputes AS
SELECT p.prediction_id,p.revision,p.candidate_id,p.decision_at,d.receipt AS source_receipt,
       o.feature_snapshot_id,encode(o.feature_sha256,'hex') AS feature_sha256,
       o.feature_event_time,o.feature_available_at,p.deliveries,
       a.approval_id,a.approved_at
FROM ml_control.model_prediction_index p
JOIN ml_control.prediction_delivery d USING(prediction_id,revision,candidate_id)
JOIN ml_control.prediction_observation o USING(receipt)
LEFT JOIN ml_control.prediction_resolution_approval a
  ON a.prediction_id=p.prediction_id AND a.previous_revision=p.revision
WHERE p.channel='REALTIME' AND p.status='DISPUTED' AND d.score IS NOT NULL
  AND o.feature_sha256 IS NOT NULL
  AND NOT EXISTS (
      SELECT 1 FROM ml_control.model_prediction_index later
      WHERE later.channel=p.channel AND later.prediction_id=p.prediction_id AND later.revision>p.revision
  );
