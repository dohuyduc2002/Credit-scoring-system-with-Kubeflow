"""Feature store names shared with clients; importing this does not need Feast."""

PROJECT = "credit"
ENTITY_KEY = "sk_id_curr"
BATCH_VIEW = "applicant_credit"
STREAM_VIEW = "applicant_bureau_realtime"
PUSH_SOURCE = "applicant_bureau_push"
FEATURE_SERVICE = "credit_underwriting"
# The fields of the credit.bureau-features topic, also part of the batch view.
BUREAU_FEATURES = (
    "bureau_loan_count",
    "bureau_active_count",
    "bureau_credit_sum",
    "bureau_debt_sum",
    "bureau_overdue_sum",
    "bureau_days_credit_max",
)
