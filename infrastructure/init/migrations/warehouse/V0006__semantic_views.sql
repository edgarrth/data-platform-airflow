CREATE SCHEMA semantic;
CREATE SCHEMA semantic_candidate;
CREATE SCHEMA semantic_source;
REVOKE ALL ON SCHEMA semantic,semantic_candidate,semantic_source FROM PUBLIC;
CREATE TABLE ops.semantic_proposal (
 model text PRIMARY KEY CHECK(model='payments'),
 semantic_release_id text NOT NULL REFERENCES ops.semantic_release_ledger
);
CREATE TABLE ops.semantic_manifest (
 semantic_release_id text PRIMARY KEY REFERENCES ops.semantic_release_ledger,
 body jsonb NOT NULL, tests jsonb, catalog jsonb, validated_at timestamptz,
 published_at timestamptz, acknowledged_at timestamptz,
 CHECK(validated_at IS NULL OR (tests IS NOT NULL AND catalog IS NOT NULL)),
 CHECK(published_at IS NULL OR validated_at IS NOT NULL),
 CHECK(acknowledged_at IS NULL OR published_at IS NOT NULL)
);
CREATE VIEW semantic_source.releases WITH (security_barrier=true) AS
 SELECT 'candidate' scope,r.semantic_release_id,r.gold_release_id::uuid AS release_id,
        r.model_version,encode(r.manifest_sha256,'hex') AS manifest_sha256,m.body
 FROM ops.semantic_proposal a JOIN ops.semantic_release_ledger r USING(semantic_release_id)
 JOIN ops.semantic_manifest m USING(semantic_release_id)
 WHERE r.status IN ('CANDIDATE','CERTIFIED')
 UNION ALL
 SELECT 'active',r.semantic_release_id,r.gold_release_id::uuid,
        r.model_version,encode(r.manifest_sha256,'hex'),m.body
 FROM ops.active_semantic_release a JOIN ops.semantic_release_ledger r USING(semantic_release_id)
 JOIN ops.semantic_manifest m USING(semantic_release_id)
 WHERE a.model='payments' AND r.status='CERTIFIED' AND m.published_at IS NOT NULL;

CREATE VIEW semantic_source.payment_activity WITH (security_barrier=true) AS
 SELECT r.scope,
        (payload->>'transaction_id')::text AS transaction_id,
        (payload->>'business_date')::date AS business_date,
        (payload->>'merchant_id')::text AS merchant_id,
        (payload->>'merchant_category')::text AS merchant_category,
        (payload->>'currency')::text AS currency,
        CASE WHEN payload->>'status'='CAPTURED' THEN (payload->>'amount')::numeric(24,2) ELSE 0::numeric(24,2) END AS captured_amount,
        (payload->>'status')::text AS payment_status
 FROM semantic_source.releases r JOIN gold_store.projection p USING(release_id)
 WHERE p.dataset='fct_payments';
CREATE VIEW semantic_candidate.payment_activity WITH (security_barrier=true) AS
 SELECT transaction_id, business_date, merchant_id, merchant_category, currency, captured_amount, payment_status
 FROM semantic_source.payment_activity WHERE scope='candidate';
CREATE VIEW semantic.payment_activity WITH (security_barrier=true) AS
 SELECT transaction_id, business_date, merchant_id, merchant_category, currency, captured_amount, payment_status
 FROM semantic_source.payment_activity WHERE scope='active';

CREATE VIEW semantic_source.authorization_activity WITH (security_barrier=true) AS
 SELECT r.scope,
        (payload->>'authorization_id')::text AS authorization_id,
        (payload->>'business_date')::date AS business_date,
        (payload->>'merchant_id')::text AS merchant_id,
        (payload->>'currency')::text AS currency,
        (payload->>'amount')::numeric(24,2) AS amount,
        (payload->>'status' IN ('APPROVED','DECLINED')) AS eligible_flag,
        (payload->>'status'='APPROVED') AS approved_flag
 FROM semantic_source.releases r JOIN gold_store.projection p USING(release_id)
 WHERE p.dataset='fct_authorizations';
CREATE VIEW semantic_candidate.authorization_activity WITH (security_barrier=true) AS
 SELECT authorization_id, business_date, merchant_id, currency, amount, eligible_flag, approved_flag
 FROM semantic_source.authorization_activity WHERE scope='candidate';
CREATE VIEW semantic.authorization_activity WITH (security_barrier=true) AS
 SELECT authorization_id, business_date, merchant_id, currency, amount, eligible_flag, approved_flag
 FROM semantic_source.authorization_activity WHERE scope='active';

CREATE VIEW semantic_source.daily_payment_metrics WITH (security_barrier=true) AS
 SELECT r.scope,
        (payload->>'business_date')::date AS business_date,
        (payload->>'currency')::text AS currency,
        (payload->>'captures')::bigint AS captured_count,
        (payload->>'captured_amount')::numeric(24,2) AS captured_volume,
        (payload->>'authorizations')::bigint AS eligible_authorizations,
        (payload->>'approved')::bigint AS approved_authorizations,
        (payload->>'authorization_approval_rate')::numeric(24,8) AS approval_rate,
        (payload->>'average_ticket')::numeric(24,8) AS average_ticket
 FROM semantic_source.releases r JOIN gold_store.projection p USING(release_id)
 WHERE p.dataset='mart_daily_payment_metrics';
CREATE VIEW semantic_candidate.daily_payment_metrics WITH (security_barrier=true) AS
 SELECT business_date, currency, captured_count, captured_volume, eligible_authorizations, approved_authorizations, approval_rate, average_ticket
 FROM semantic_source.daily_payment_metrics WHERE scope='candidate';
CREATE VIEW semantic.daily_payment_metrics WITH (security_barrier=true) AS
 SELECT business_date, currency, captured_count, captured_volume, eligible_authorizations, approved_authorizations, approval_rate, average_ticket
 FROM semantic_source.daily_payment_metrics WHERE scope='active';

CREATE VIEW semantic_source.merchant_performance WITH (security_barrier=true) AS
 SELECT r.scope,
        (payload->>'business_date')::date AS business_date,
        (payload->>'merchant_id')::text AS merchant_id,
        (payload->>'currency')::text AS currency,
        (payload->>'captures')::bigint AS captured_count,
        (payload->>'captured_amount')::numeric(24,2) AS captured_volume,
        (payload->>'fees')::numeric(24,2) AS fees,
        (payload->>'net')::numeric(24,2) AS net_settlement,
        (payload->>'average_ticket')::numeric(24,8) AS average_ticket
 FROM semantic_source.releases r JOIN gold_store.projection p USING(release_id)
 WHERE p.dataset='mart_merchant_metrics';
CREATE VIEW semantic_candidate.merchant_performance WITH (security_barrier=true) AS
 SELECT business_date, merchant_id, currency, captured_count, captured_volume, fees, net_settlement, average_ticket
 FROM semantic_source.merchant_performance WHERE scope='candidate';
CREATE VIEW semantic.merchant_performance WITH (security_barrier=true) AS
 SELECT business_date, merchant_id, currency, captured_count, captured_volume, fees, net_settlement, average_ticket
 FROM semantic_source.merchant_performance WHERE scope='active';

CREATE VIEW semantic_source.settlement_reconciliation WITH (security_barrier=true) AS
 SELECT r.scope,
        (payload->>'business_date')::date AS business_date,
        (payload->>'merchant_id')::text AS merchant_id,
        (payload->>'currency')::text AS currency,
        (payload->>'expected_net')::numeric(24,2) AS expected_amount,
        (payload->>'reported_net')::numeric(24,2) AS settled_amount,
        (payload->>'explained')::numeric(24,2) AS explained_difference,
        (payload->>'unexplained')::numeric(24,2) AS reconciliation_gap,
        CASE WHEN (payload->>'unexplained')::numeric=0 THEN 'RECONCILED' ELSE 'GAP' END AS status
 FROM semantic_source.releases r JOIN gold_store.projection p USING(release_id)
 WHERE p.dataset='mart_reconciliation';
CREATE VIEW semantic_candidate.settlement_reconciliation WITH (security_barrier=true) AS
 SELECT business_date, merchant_id, currency, expected_amount, settled_amount, explained_difference, reconciliation_gap, status
 FROM semantic_source.settlement_reconciliation WHERE scope='candidate';
CREATE VIEW semantic.settlement_reconciliation WITH (security_barrier=true) AS
 SELECT business_date, merchant_id, currency, expected_amount, settled_amount, explained_difference, reconciliation_gap, status
 FROM semantic_source.settlement_reconciliation WHERE scope='active';

CREATE VIEW semantic_source.dispute_metrics WITH (security_barrier=true) AS
 SELECT r.scope,
        (payload->>'business_date')::date AS capture_cohort_date,
        (payload->>'merchant_id')::text AS merchant_id,
        (payload->>'currency')::text AS currency,
        (payload->>'captures')::bigint AS cohort_captured_count,
        (payload->>'losses')::bigint AS final_chargeback_count,
        (payload->>'disputed')::numeric(24,2) AS disputed_amount,
        (payload->>'chargeback_rate')::numeric(24,8) AS chargeback_rate,
        'UNASSESSED'::text AS cohort_maturity
 FROM semantic_source.releases r JOIN gold_store.projection p USING(release_id)
 WHERE p.dataset='mart_risk_disputes';
CREATE VIEW semantic_candidate.dispute_metrics WITH (security_barrier=true) AS
 SELECT capture_cohort_date, merchant_id, currency, cohort_captured_count, final_chargeback_count, disputed_amount, chargeback_rate, cohort_maturity
 FROM semantic_source.dispute_metrics WHERE scope='candidate';
CREATE VIEW semantic.dispute_metrics WITH (security_barrier=true) AS
 SELECT capture_cohort_date, merchant_id, currency, cohort_captured_count, final_chargeback_count, disputed_amount, chargeback_rate, cohort_maturity
 FROM semantic_source.dispute_metrics WHERE scope='active';

CREATE VIEW semantic_source.merchant_directory WITH (security_barrier=true) AS
 SELECT r.scope,
        (payload->>'merchant_id')::text AS merchant_id,
        (payload->>'name_synthetic')::text AS merchant_label,
        (payload->>'mcc')::text AS merchant_category,
        (payload->>'status')::text AS status
 FROM semantic_source.releases r JOIN gold_store.projection p USING(release_id)
 WHERE p.dataset='dim_merchant' AND (payload->>'is_current')::boolean;
CREATE VIEW semantic_candidate.merchant_directory WITH (security_barrier=true) AS
 SELECT merchant_id, merchant_label, merchant_category, status
 FROM semantic_source.merchant_directory WHERE scope='candidate';
CREATE VIEW semantic.merchant_directory WITH (security_barrier=true) AS
 SELECT merchant_id, merchant_label, merchant_category, status
 FROM semantic_source.merchant_directory WHERE scope='active';

CREATE VIEW semantic.release_context WITH (security_barrier=true) AS
 SELECT semantic_release_id,release_id AS gold_release_id,model_version,manifest_sha256,body
 FROM semantic_source.releases WHERE scope='active';
