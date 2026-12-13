CREATE SCHEMA delivery;
REVOKE ALL ON SCHEMA delivery FROM PUBLIC;
CREATE VIEW delivery.obligation WITH (security_barrier=true) AS
 SELECT o.* FROM ops.delivery_obligation o
 JOIN ops.gold_release g USING(publication_id,release_id) WHERE g.status='CERTIFIED';
CREATE VIEW delivery.settlements WITH (security_barrier=true) AS
 SELECT o.publication_id,o.target_id,g.settlement_id,g.business_date,g.merchant_id,g.currency,
        g.gross_amount,g.fee,g.adjustment_total,g.net_current,g.beneficiary_account_masked
 FROM delivery.obligation o JOIN gold_store.fct_settlements g ON g.gold_release_id=o.release_id::text
 WHERE g.business_date>=o.window_start AND g.business_date<o.window_end;
