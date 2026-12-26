"""Feature store names shared with clients; importing this does not need Feast.

Each view has one producer. The application and bureau features reach the online store only through
the stream (CDC -> Kafka -> Flink -> feature writer -> Feast push). The history of earlier loans is
rebuilt by dbt and materialized.
"""

PROJECT = "credit"
ENTITY_KEY = "sk_id_curr"
APPLICATION_VIEW = "applicant_application"
APPLICATION_PUSH_SOURCE = "applicant_application_push"
BUREAU_VIEW = "applicant_bureau_realtime"
BUREAU_PUSH_SOURCE = "applicant_bureau_push"
HISTORY_VIEW = "applicant_history"
FEATURE_SERVICE = "credit_underwriting"

# The fields of the credit.application-features topic: the application itself and what is derived
# from it.
APPLICATION_FEATURES = (
    "amt_income_total",
    "amt_credit",
    "amt_annuity",
    "amt_goods_price",
    "cnt_children",
    "cnt_fam_members",
    "region_population_relative",
    "region_rating_client",
    "age_years",
    "employed_years",
    "registration_years",
    "id_publish_years",
    "own_car_age",
    "ext_source_1",
    "ext_source_2",
    "ext_source_3",
    "ext_source_mean",
    "credit_income_ratio",
    "annuity_income_ratio",
    "credit_goods_ratio",
    "name_contract_type",
    "code_gender",
    "flag_own_car",
    "flag_own_realty",
    "name_income_type",
    "name_education_type",
    "name_family_status",
    "name_housing_type",
    "occupation_type",
    "organization_type",
)
# The fields of the credit.bureau-features topic.
BUREAU_FEATURES = (
    "bureau_loan_count",
    "bureau_active_count",
    "bureau_credit_sum",
    "bureau_debt_sum",
    "bureau_overdue_sum",
    "bureau_days_credit_max",
)
HISTORY_FEATURES = (
    "prev_application_count",
    "prev_refused_count",
    "prev_approved_rate",
    "inst_late_payment_rate",
    "inst_payment_ratio_mean",
    "pos_dpd_max",
    "cc_utilization_avg",
)
VIEWS = {
    APPLICATION_VIEW: APPLICATION_FEATURES,
    BUREAU_VIEW: BUREAU_FEATURES,
    HISTORY_VIEW: HISTORY_FEATURES,
}
