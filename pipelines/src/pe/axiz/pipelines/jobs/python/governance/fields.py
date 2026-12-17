"""Campos revisados de v2.13. Ampliar sólo junto al contrato correspondiente."""

FACTS = {
    "credit": "fct_credit_exposure",
    "merchant": "fct_merchant_obligation",
    "fraud": "fct_fraud_outcome",
}
SILVER = {
    "credit": "credit_account_history",
    "merchant": "merchant_obligation_history",
    "fraud": "fraud_case_history",
}
OUTCOME_TABLES = {
    "credit": ("credit_installment_history", "fct_credit_repayment"),
    "merchant": ("merchant_loss_history", "fct_merchant_loss"),
}
RISK_MARTS = {family: f"mart_{family}_risk_history" for family in FACTS}
RISK_EVALUATION_MART = "mart_risk_model_metrics"
RISK_EVALUATION_COLUMNS = (
    "source_id model_id candidate_id evaluation_revision label_release_id as_of "
    "channel week_start week_end state observations mature_observations adverse_outcomes horizon_days "
    "observed_adverse_rate scored_exposure probability_weighted_exposure weighted_probability "
    "synthetic_lgd expected_loss fraud_amount_detected fraud_amount_missed fpr"
)
OUTCOME_COLUMNS = "source_id family entity_id merchant_id customer_id t0 outcome_status label_available_at event_date days_past_due"
RISK_MART_COLUMNS = "source_id cohort_date as_of horizon_days observations mature_observations adverse_outcomes exposure exposure_at_risk"


HISTORY_COLUMNS = "source_id family entity_id merchant_id customer_id t0 observed_at available_at exposure activity ratio anomaly audit_group outcome_status label_available_at event_date days_past_due"
COLUMNS = {
    "authorization_activity": "authorization_id business_date merchant_id currency amount eligible_flag approved_flag",
    "authorizations": "merchant_id card_id authorization_id amount currency status occurred_at source_version customer_id",
    "cards": "card_id customer_id product status source_version updated_at valid_from valid_to is_current record_id",
    "customers": "customer_id segment country source_version updated_at deleted valid_from valid_to is_current record_id",
    "daily_payment_metrics": "business_date currency captured_count captured_volume eligible_authorizations approved_authorizations approval_rate average_ticket",
    "dim_currency": "currency target_currency",
    "dim_customer": "customer_id segment country",
    "dim_date": "business_date",
    "dim_merchant": "merchant_key merchant_id name_synthetic mcc status valid_from valid_to is_current",
    "dispute_metrics": "capture_cohort_date merchant_id currency cohort_captured_count final_chargeback_count disputed_amount chargeback_rate cohort_maturity",
    "disputes": "transaction_id currency dispute_id amount status reason updated_at source_version merchant_id captured",
    "fct_authorizations": "merchant_id card_id authorization_id amount currency status occurred_at source_version customer_id business_date",
    "fct_disputes": "transaction_id currency dispute_id amount status reason updated_at source_version merchant_id captured business_date",
    "fct_payments": "authorization_id card_id merchant_id currency event_id transaction_id amount status business_date occurred_at source_version customer_id authorized_amount approved_at merchant_key merchant_category",
    "fct_settlements": "settlement_id transaction_id gross_amount fee net_amount currency business_date beneficiary_account_ciphertext beneficiary_account_masked crypto_record_version crypto_profile_version crypto_contract_version crypto_keyset_ref crypto_keyset_version merchant_id fee_id included post net_expected net_current silver_revision included_adjustment_total post_adjustment_total adjustment_total",
    "fx_rates": "business_id currency target_currency business_date rate",
    "mart_daily_payment_metrics": "business_date currency authorizations approved captures captured_amount authorization_approval_rate average_ticket",
    "mart_merchant_metrics": "business_date merchant_id currency captures captured_amount average_ticket fees net disputes",
    "mart_reconciliation": "business_date merchant_id currency expected_net reported_net explained unexplained",
    "mart_risk_disputes": "business_date merchant_id currency captures disputes disputed losses loss_amount chargeback_rate",
    "merchant_directory": "merchant_id merchant_label merchant_category status",
    "merchant_performance": "business_date merchant_id currency captured_count captured_volume fees net_settlement average_ticket",
    "merchants": "merchant_id name_synthetic mcc status source_version updated_at deleted valid_from valid_to is_current record_id",
    "payment_activity": "transaction_id business_date merchant_id merchant_category currency captured_amount payment_status",
    "payments": "authorization_id card_id merchant_id currency event_id transaction_id amount status business_date occurred_at source_version customer_id authorized_amount approved_at",
    "profiles": "business_id customer_ref segment country business_date",
    "settlement_reconciliation": "business_date merchant_id currency expected_amount settled_amount explained_difference reconciliation_gap status",
    "settlements": "settlement_id transaction_id gross_amount fee net_amount currency business_date beneficiary_account_ciphertext beneficiary_account_masked crypto_record_version crypto_profile_version crypto_contract_version crypto_keyset_ref crypto_keyset_version merchant_id fee_id included post net_expected net_current silver_revision",
    "terminals": "terminal_id merchant_id location_code source_version updated_at valid_from valid_to is_current record_id",
}
COLUMNS.update(
    customer_history=COLUMNS["customers"] + " attribute_hash source_system monthly_income",
    merchant_history=COLUMNS["merchants"] + " attribute_hash source_system",
    entity_key_map="mapping_id source_system entity_type source_key canonical_key valid_from valid_to",
)
COLUMNS.update({name: HISTORY_COLUMNS for name in SILVER.values()})
COLUMNS.update({name: HISTORY_COLUMNS + " label" for name in FACTS.values()})
COLUMNS.update({silver: OUTCOME_COLUMNS for silver, _ in OUTCOME_TABLES.values()})
COLUMNS.update({fact: OUTCOME_COLUMNS + " label" for _, fact in OUTCOME_TABLES.values()})
COLUMNS.update({mart: RISK_MART_COLUMNS for mart in RISK_MARTS.values()})
for table in (SILVER["merchant"], FACTS["merchant"], RISK_MARTS["merchant"]):
    COLUMNS[table] += " merchant_category"
COLUMNS[RISK_EVALUATION_MART] = RISK_EVALUATION_COLUMNS
COLUMNS.update(
    {
        family + "_risk_metrics": (
            "cohort_date as_of horizon_days observations mature_observations adverse_outcomes "
            "observed_adverse_rate exposure exposure_at_risk cohort_end model_version inference_channel "
            "evaluation_revision label_release_id state weighted_probability synthetic_lgd expected_loss "
            "fraud_amount_detected fraud_amount_missed fpr"
        )
        for family in FACTS
    }
)
COLUMNS["merchant_risk_metrics"] += " merchant_category"
RISK_EDGES = [("silver." + SILVER[k], "gold." + v) for k, v in FACTS.items()]
RISK_EDGES.extend(("silver." + silver, "gold." + fact) for silver, fact in OUTCOME_TABLES.values())
RISK_MART_EDGES = [("gold." + fact, "gold." + RISK_MARTS[family]) for family, fact in FACTS.items()]
