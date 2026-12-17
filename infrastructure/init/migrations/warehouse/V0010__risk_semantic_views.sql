CREATE VIEW semantic_source.credit_risk_metrics WITH (security_barrier=true) AS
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
       (p.payload->>'exposure_at_risk')::numeric(24,2) AS exposure_at_risk
FROM semantic_source.releases r
JOIN gold_store.projection p USING(release_id)
WHERE p.dataset='mart_credit_risk_history';

CREATE VIEW semantic_candidate.credit_risk_metrics WITH (security_barrier=true) AS
SELECT cohort_date,as_of,horizon_days,observations,mature_observations,adverse_outcomes,observed_adverse_rate,exposure,exposure_at_risk
FROM semantic_source.credit_risk_metrics WHERE scope='candidate';

CREATE VIEW semantic.credit_risk_metrics WITH (security_barrier=true) AS
SELECT cohort_date,as_of,horizon_days,observations,mature_observations,adverse_outcomes,observed_adverse_rate,exposure,exposure_at_risk
FROM semantic_source.credit_risk_metrics WHERE scope='active';

CREATE VIEW semantic_source.fraud_risk_metrics WITH (security_barrier=true) AS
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
       (p.payload->>'exposure_at_risk')::numeric(24,2) AS exposure_at_risk
FROM semantic_source.releases r
JOIN gold_store.projection p USING(release_id)
WHERE p.dataset='mart_fraud_risk_history';

CREATE VIEW semantic_candidate.fraud_risk_metrics WITH (security_barrier=true) AS
SELECT cohort_date,as_of,horizon_days,observations,mature_observations,adverse_outcomes,observed_adverse_rate,exposure,exposure_at_risk
FROM semantic_source.fraud_risk_metrics WHERE scope='candidate';

CREATE VIEW semantic.fraud_risk_metrics WITH (security_barrier=true) AS
SELECT cohort_date,as_of,horizon_days,observations,mature_observations,adverse_outcomes,observed_adverse_rate,exposure,exposure_at_risk
FROM semantic_source.fraud_risk_metrics WHERE scope='active';

CREATE VIEW semantic_source.merchant_risk_metrics WITH (security_barrier=true) AS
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
       (p.payload->>'exposure_at_risk')::numeric(24,2) AS exposure_at_risk
FROM semantic_source.releases r
JOIN gold_store.projection p USING(release_id)
WHERE p.dataset='mart_merchant_risk_history';

CREATE VIEW semantic_candidate.merchant_risk_metrics WITH (security_barrier=true) AS
SELECT cohort_date,as_of,horizon_days,observations,mature_observations,adverse_outcomes,observed_adverse_rate,exposure,exposure_at_risk
FROM semantic_source.merchant_risk_metrics WHERE scope='candidate';

CREATE VIEW semantic.merchant_risk_metrics WITH (security_barrier=true) AS
SELECT cohort_date,as_of,horizon_days,observations,mature_observations,adverse_outcomes,observed_adverse_rate,exposure,exposure_at_risk
FROM semantic_source.merchant_risk_metrics WHERE scope='active';
