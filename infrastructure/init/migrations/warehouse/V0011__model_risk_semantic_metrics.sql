CREATE OR REPLACE VIEW semantic_source.credit_risk_metrics WITH (security_barrier=true) AS
SELECT r.scope,
       (p.payload->>'cohort_date')::date AS cohort_date,
       (p.payload->>'as_of')::date AS as_of,
       (p.payload->>'horizon_days')::integer AS horizon_days,
       (p.payload->>'observations')::bigint AS observations,
       (p.payload->>'mature_observations')::bigint AS mature_observations,
       (p.payload->>'adverse_outcomes')::bigint AS adverse_outcomes,
       ((p.payload->>'adverse_outcomes')::numeric /
           nullif((p.payload->>'mature_observations')::numeric,0))::numeric(24,8) AS observed_adverse_rate,
       (p.payload->>'exposure')::numeric(24,2) AS exposure,
       (p.payload->>'exposure_at_risk')::numeric(24,2) AS exposure_at_risk,
       (p.payload->>'cohort_date')::date AS cohort_end,
       NULL::text AS model_version,NULL::text AS inference_channel,NULL::bigint AS evaluation_revision,
       NULL::text AS label_release_id,NULL::text AS state,
       NULL::numeric(24,8) AS weighted_probability,NULL::numeric(24,8) AS synthetic_lgd,
       NULL::numeric(24,2) AS expected_loss,NULL::numeric(24,2) AS fraud_amount_detected,
       NULL::numeric(24,2) AS fraud_amount_missed,NULL::numeric(24,8) AS fpr
FROM semantic_source.releases r
JOIN gold_store.projection p USING(release_id)
WHERE p.dataset='mart_credit_risk_history'
UNION ALL
SELECT r.scope,
       (p.payload->>'week_start')::date,(p.payload->>'as_of')::date,
       (p.payload->>'horizon_days')::integer,(p.payload->>'observations')::bigint,
       (p.payload->>'mature_observations')::bigint,(p.payload->>'adverse_outcomes')::bigint,
       (p.payload->>'observed_adverse_rate')::numeric(24,8),
       (p.payload->>'scored_exposure')::numeric(24,2),NULL::numeric(24,2),
       (p.payload->>'week_end')::date,p.payload->>'candidate_id',p.payload->>'channel',
       (p.payload->>'evaluation_revision')::bigint,p.payload->>'label_release_id',p.payload->>'state',
       (p.payload->>'weighted_probability')::numeric(24,8),(p.payload->>'synthetic_lgd')::numeric(24,8),
       (p.payload->>'expected_loss')::numeric(24,2),(p.payload->>'fraud_amount_detected')::numeric(24,2),
       (p.payload->>'fraud_amount_missed')::numeric(24,2),(p.payload->>'fpr')::numeric(24,8)
FROM semantic_source.releases r
JOIN gold_store.projection p USING(release_id)
WHERE p.dataset='mart_risk_model_metrics' AND p.payload->>'model_id'='credit_risk_scoring';

CREATE OR REPLACE VIEW semantic_candidate.credit_risk_metrics WITH (security_barrier=true) AS
SELECT cohort_date,as_of,horizon_days,observations,mature_observations,adverse_outcomes,
       observed_adverse_rate,exposure,exposure_at_risk,cohort_end,model_version,inference_channel,
       evaluation_revision,label_release_id,state,weighted_probability,synthetic_lgd,expected_loss,
       fraud_amount_detected,fraud_amount_missed,fpr
FROM semantic_source.credit_risk_metrics WHERE scope='candidate';

CREATE OR REPLACE VIEW semantic.credit_risk_metrics WITH (security_barrier=true) AS
SELECT cohort_date,as_of,horizon_days,observations,mature_observations,adverse_outcomes,
       observed_adverse_rate,exposure,exposure_at_risk,cohort_end,model_version,inference_channel,
       evaluation_revision,label_release_id,state,weighted_probability,synthetic_lgd,expected_loss,
       fraud_amount_detected,fraud_amount_missed,fpr
FROM semantic_source.credit_risk_metrics WHERE scope='active';

CREATE OR REPLACE VIEW semantic_source.fraud_risk_metrics WITH (security_barrier=true) AS
SELECT r.scope,
       (p.payload->>'cohort_date')::date AS cohort_date,
       (p.payload->>'as_of')::date AS as_of,
       (p.payload->>'horizon_days')::integer AS horizon_days,
       (p.payload->>'observations')::bigint AS observations,
       (p.payload->>'mature_observations')::bigint AS mature_observations,
       (p.payload->>'adverse_outcomes')::bigint AS adverse_outcomes,
       ((p.payload->>'adverse_outcomes')::numeric /
           nullif((p.payload->>'mature_observations')::numeric,0))::numeric(24,8) AS observed_adverse_rate,
       (p.payload->>'exposure')::numeric(24,2) AS exposure,
       (p.payload->>'exposure_at_risk')::numeric(24,2) AS exposure_at_risk,
       (p.payload->>'cohort_date')::date AS cohort_end,
       NULL::text AS model_version,NULL::text AS inference_channel,NULL::bigint AS evaluation_revision,
       NULL::text AS label_release_id,NULL::text AS state,
       NULL::numeric(24,8) AS weighted_probability,NULL::numeric(24,8) AS synthetic_lgd,
       NULL::numeric(24,2) AS expected_loss,NULL::numeric(24,2) AS fraud_amount_detected,
       NULL::numeric(24,2) AS fraud_amount_missed,NULL::numeric(24,8) AS fpr
FROM semantic_source.releases r
JOIN gold_store.projection p USING(release_id)
WHERE p.dataset='mart_fraud_risk_history'
UNION ALL
SELECT r.scope,
       (p.payload->>'week_start')::date,(p.payload->>'as_of')::date,
       (p.payload->>'horizon_days')::integer,(p.payload->>'observations')::bigint,
       (p.payload->>'mature_observations')::bigint,(p.payload->>'adverse_outcomes')::bigint,
       (p.payload->>'observed_adverse_rate')::numeric(24,8),
       (p.payload->>'scored_exposure')::numeric(24,2),NULL::numeric(24,2),
       (p.payload->>'week_end')::date,p.payload->>'candidate_id',p.payload->>'channel',
       (p.payload->>'evaluation_revision')::bigint,p.payload->>'label_release_id',p.payload->>'state',
       (p.payload->>'weighted_probability')::numeric(24,8),(p.payload->>'synthetic_lgd')::numeric(24,8),
       (p.payload->>'expected_loss')::numeric(24,2),(p.payload->>'fraud_amount_detected')::numeric(24,2),
       (p.payload->>'fraud_amount_missed')::numeric(24,2),(p.payload->>'fpr')::numeric(24,8)
FROM semantic_source.releases r
JOIN gold_store.projection p USING(release_id)
WHERE p.dataset='mart_risk_model_metrics' AND p.payload->>'model_id'='transaction_fraud_detection';

CREATE OR REPLACE VIEW semantic_candidate.fraud_risk_metrics WITH (security_barrier=true) AS
SELECT cohort_date,as_of,horizon_days,observations,mature_observations,adverse_outcomes,
       observed_adverse_rate,exposure,exposure_at_risk,cohort_end,model_version,inference_channel,
       evaluation_revision,label_release_id,state,weighted_probability,synthetic_lgd,expected_loss,
       fraud_amount_detected,fraud_amount_missed,fpr
FROM semantic_source.fraud_risk_metrics WHERE scope='candidate';

CREATE OR REPLACE VIEW semantic.fraud_risk_metrics WITH (security_barrier=true) AS
SELECT cohort_date,as_of,horizon_days,observations,mature_observations,adverse_outcomes,
       observed_adverse_rate,exposure,exposure_at_risk,cohort_end,model_version,inference_channel,
       evaluation_revision,label_release_id,state,weighted_probability,synthetic_lgd,expected_loss,
       fraud_amount_detected,fraud_amount_missed,fpr
FROM semantic_source.fraud_risk_metrics WHERE scope='active';

CREATE OR REPLACE VIEW semantic_source.merchant_risk_metrics WITH (security_barrier=true) AS
SELECT r.scope,
       (p.payload->>'cohort_date')::date AS cohort_date,
       (p.payload->>'as_of')::date AS as_of,
       (p.payload->>'horizon_days')::integer AS horizon_days,
       (p.payload->>'observations')::bigint AS observations,
       (p.payload->>'mature_observations')::bigint AS mature_observations,
       (p.payload->>'adverse_outcomes')::bigint AS adverse_outcomes,
       ((p.payload->>'adverse_outcomes')::numeric /
           nullif((p.payload->>'mature_observations')::numeric,0))::numeric(24,8) AS observed_adverse_rate,
       (p.payload->>'exposure')::numeric(24,2) AS exposure,
       (p.payload->>'exposure_at_risk')::numeric(24,2) AS exposure_at_risk,
       (p.payload->>'cohort_date')::date AS cohort_end,
       NULL::text AS model_version,NULL::text AS inference_channel,NULL::bigint AS evaluation_revision,
       NULL::text AS label_release_id,NULL::text AS state,
       NULL::numeric(24,8) AS weighted_probability,NULL::numeric(24,8) AS synthetic_lgd,
       NULL::numeric(24,2) AS expected_loss,NULL::numeric(24,2) AS fraud_amount_detected,
       NULL::numeric(24,2) AS fraud_amount_missed,NULL::numeric(24,8) AS fpr,
       p.payload->>'merchant_category' AS merchant_category
FROM semantic_source.releases r
JOIN gold_store.projection p USING(release_id)
WHERE p.dataset='mart_merchant_risk_history'
UNION ALL
SELECT r.scope,
       (p.payload->>'week_start')::date,(p.payload->>'as_of')::date,
       (p.payload->>'horizon_days')::integer,(p.payload->>'observations')::bigint,
       (p.payload->>'mature_observations')::bigint,(p.payload->>'adverse_outcomes')::bigint,
       (p.payload->>'observed_adverse_rate')::numeric(24,8),
       (p.payload->>'scored_exposure')::numeric(24,2),NULL::numeric(24,2),
       (p.payload->>'week_end')::date,p.payload->>'candidate_id',p.payload->>'channel',
       (p.payload->>'evaluation_revision')::bigint,p.payload->>'label_release_id',p.payload->>'state',
       (p.payload->>'weighted_probability')::numeric(24,8),(p.payload->>'synthetic_lgd')::numeric(24,8),
       (p.payload->>'expected_loss')::numeric(24,2),(p.payload->>'fraud_amount_detected')::numeric(24,2),
       (p.payload->>'fraud_amount_missed')::numeric(24,2),(p.payload->>'fpr')::numeric(24,8),NULL::text
FROM semantic_source.releases r
JOIN gold_store.projection p USING(release_id)
WHERE p.dataset='mart_risk_model_metrics' AND p.payload->>'model_id'='merchant_risk_scoring';

CREATE OR REPLACE VIEW semantic_candidate.merchant_risk_metrics WITH (security_barrier=true) AS
SELECT cohort_date,as_of,horizon_days,observations,mature_observations,adverse_outcomes,
       observed_adverse_rate,exposure,exposure_at_risk,cohort_end,model_version,inference_channel,
       evaluation_revision,label_release_id,state,weighted_probability,synthetic_lgd,expected_loss,
       fraud_amount_detected,fraud_amount_missed,fpr,merchant_category
FROM semantic_source.merchant_risk_metrics WHERE scope='candidate';

CREATE OR REPLACE VIEW semantic.merchant_risk_metrics WITH (security_barrier=true) AS
SELECT cohort_date,as_of,horizon_days,observations,mature_observations,adverse_outcomes,
       observed_adverse_rate,exposure,exposure_at_risk,cohort_end,model_version,inference_channel,
       evaluation_revision,label_release_id,state,weighted_probability,synthetic_lgd,expected_loss,
       fraud_amount_detected,fraud_amount_missed,fpr,merchant_category
FROM semantic_source.merchant_risk_metrics WHERE scope='active';
