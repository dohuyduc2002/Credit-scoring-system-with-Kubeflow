"""Columns and types of the seven Home Credit source tables (Kaggle names, lower-cased)."""

from __future__ import annotations

from datetime import date, timedelta
from hashlib import blake2b

import pyarrow as pa

SENTINEL_DAYS_EMPLOYED = 365243
FIRST_APPLICATION_DATE = date(2023, 1, 1)
APPLICATION_WINDOW_DAYS = 1096

_TYPES = {
    "i": (pa.int64(), "Int64"),
    "f": (pa.float64(), "Float64"),
    "s": (pa.string(), "String"),
    "d": (pa.date32(), "Date32"),
}


def _cols(spec: str, kind: str) -> list[tuple[str, str]]:
    return [(name, kind) for name in spec.split()]


_BUILDING = [
    "apartments",
    "basementarea",
    "years_beginexpluatation",
    "years_build",
    "commonarea",
    "elevators",
    "entrances",
    "floorsmax",
    "floorsmin",
    "landarea",
    "livingapartments",
    "livingarea",
    "nonlivingapartments",
    "nonlivingarea",
]

APPLICATIONS = [
    *_cols("sk_id_curr target", "i"),
    *_cols("name_contract_type code_gender flag_own_car flag_own_realty", "s"),
    *_cols("cnt_children", "i"),
    *_cols("amt_income_total amt_credit amt_annuity amt_goods_price", "f"),
    *_cols(
        "name_type_suite name_income_type name_education_type name_family_status name_housing_type",
        "s",
    ),
    *_cols("region_population_relative", "f"),
    *_cols("days_birth days_employed", "i"),
    *_cols("days_registration", "f"),
    *_cols("days_id_publish", "i"),
    *_cols("own_car_age", "f"),
    *_cols("flag_mobil flag_emp_phone flag_work_phone flag_cont_mobile flag_phone flag_email", "i"),
    *_cols("occupation_type", "s"),
    *_cols("cnt_fam_members", "f"),
    *_cols("region_rating_client region_rating_client_w_city", "i"),
    *_cols("weekday_appr_process_start", "s"),
    *_cols(
        "hour_appr_process_start reg_region_not_live_region reg_region_not_work_region "
        "live_region_not_work_region reg_city_not_live_city reg_city_not_work_city "
        "live_city_not_work_city",
        "i",
    ),
    *_cols("organization_type", "s"),
    *_cols("ext_source_1 ext_source_2 ext_source_3", "f"),
    *[(f"{name}_{stat}", "f") for stat in ("avg", "mode", "medi") for name in _BUILDING],
    *_cols("fondkapremont_mode housetype_mode", "s"),
    *_cols("totalarea_mode", "f"),
    *_cols("wallsmaterial_mode emergencystate_mode", "s"),
    *_cols(
        "obs_30_cnt_social_circle def_30_cnt_social_circle obs_60_cnt_social_circle "
        "def_60_cnt_social_circle days_last_phone_change",
        "f",
    ),
    *[(f"flag_document_{i}", "i") for i in range(2, 22)],
    *[(f"amt_req_credit_bureau_{p}", "f") for p in ("hour", "day", "week", "mon", "qrt", "year")],
    ("application_date", "d"),
]

BUREAU = [
    *_cols("sk_id_curr sk_id_bureau", "i"),
    *_cols("credit_active credit_currency", "s"),
    *_cols("days_credit credit_day_overdue", "i"),
    *_cols("days_credit_enddate days_enddate_fact amt_credit_max_overdue", "f"),
    *_cols("cnt_credit_prolong", "i"),
    *_cols("amt_credit_sum amt_credit_sum_debt amt_credit_sum_limit amt_credit_sum_overdue", "f"),
    *_cols("credit_type", "s"),
    *_cols("days_credit_update", "i"),
    *_cols("amt_annuity", "f"),
]

BUREAU_BALANCE = [*_cols("sk_id_bureau months_balance", "i"), ("status", "s")]

PREVIOUS_APPLICATIONS = [
    *_cols("sk_id_prev sk_id_curr", "i"),
    *_cols("name_contract_type", "s"),
    *_cols("amt_annuity amt_application amt_credit amt_down_payment amt_goods_price", "f"),
    *_cols("weekday_appr_process_start", "s"),
    *_cols("hour_appr_process_start", "i"),
    *_cols("flag_last_appl_per_contract", "s"),
    *_cols("nflag_last_appl_in_day", "i"),
    *_cols("rate_down_payment rate_interest_primary rate_interest_privileged", "f"),
    *_cols("name_cash_loan_purpose name_contract_status", "s"),
    *_cols("days_decision", "i"),
    *_cols(
        "name_payment_type code_reject_reason name_type_suite name_client_type "
        "name_goods_category name_portfolio name_product_type channel_type",
        "s",
    ),
    *_cols("sellerplace_area", "i"),
    *_cols("name_seller_industry", "s"),
    *_cols("cnt_payment", "f"),
    *_cols("name_yield_group product_combination", "s"),
    *_cols(
        "days_first_drawing days_first_due days_last_due_1st_version days_last_due "
        "days_termination nflag_insured_on_approval",
        "f",
    ),
]

POS_CASH_BALANCE = [
    *_cols("sk_id_prev sk_id_curr months_balance", "i"),
    *_cols("cnt_instalment cnt_instalment_future", "f"),
    *_cols("name_contract_status", "s"),
    *_cols("sk_dpd sk_dpd_def", "i"),
]

INSTALLMENTS_PAYMENTS = [
    *_cols("sk_id_prev sk_id_curr", "i"),
    *_cols("num_instalment_version", "f"),
    *_cols("num_instalment_number", "i"),
    *_cols("days_instalment days_entry_payment amt_instalment amt_payment", "f"),
]

CREDIT_CARD_BALANCE = [
    *_cols("sk_id_prev sk_id_curr months_balance", "i"),
    *_cols("amt_balance", "f"),
    *_cols("amt_credit_limit_actual", "i"),
    *_cols(
        "amt_drawings_atm_current amt_drawings_current amt_drawings_other_current "
        "amt_drawings_pos_current amt_inst_min_regularity amt_payment_current "
        "amt_payment_total_current amt_receivable_principal amt_recivable amt_total_receivable "
        "cnt_drawings_atm_current cnt_drawings_current cnt_drawings_other_current "
        "cnt_drawings_pos_current cnt_instalment_mature_cum",
        "f",
    ),
    *_cols("name_contract_status", "s"),
    *_cols("sk_dpd sk_dpd_def", "i"),
]

TABLES: dict[str, list[tuple[str, str]]] = {
    "applications": APPLICATIONS,
    "bureau": BUREAU,
    "bureau_balance": BUREAU_BALANCE,
    "previous_applications": PREVIOUS_APPLICATIONS,
    "pos_cash_balance": POS_CASH_BALANCE,
    "installments_payments": INSTALLMENTS_PAYMENTS,
    "credit_card_balance": CREDIT_CARD_BALANCE,
}


def arrow_schema(table: str) -> pa.Schema:
    return pa.schema([(name, _TYPES[kind][0]) for name, kind in TABLES[table]])


# Sorting keys of the bronze tables. These columns (and application_date) are never null.
BRONZE_ORDER_BY = {
    "applications": ("sk_id_curr",),
    "bureau": ("sk_id_curr", "sk_id_bureau"),
    "bureau_balance": ("sk_id_bureau", "months_balance"),
    "previous_applications": ("sk_id_curr", "sk_id_prev"),
    "pos_cash_balance": ("sk_id_prev", "months_balance"),
    "installments_payments": ("sk_id_curr", "sk_id_prev", "num_instalment_number"),
    "credit_card_balance": ("sk_id_prev", "months_balance"),
}


def required_columns(table: str) -> set[str]:
    return {*BRONZE_ORDER_BY[table], *(["application_date"] if table == "applications" else [])}


def bronze_ddl() -> str:
    """DDL of the bronze tables; `ingestion/sql/clickhouse/002_bronze.sql` is this output.

    One partition per batch, so that loading a batch again replaces it as a whole.
    """
    statements = ["-- Rendered from data_platform.generation.schema.bronze_ddl()."]
    for table, columns in TABLES.items():
        required = required_columns(table)
        lines = [
            f"    {name} {_TYPES[kind][1]}"
            if name in required
            else f"    {name} Nullable({_TYPES[kind][1]})"
            for name, kind in columns
        ]
        lines += [
            "    _batch_id String",
            "    _source_file String",
            "    _ingested_at DateTime64(6, 'UTC')",
        ]
        body = ",\n".join(lines)
        statements.append(
            f"CREATE TABLE IF NOT EXISTS bronze.{table} (\n{body}\n)\n"
            f"ENGINE = MergeTree\nPARTITION BY _batch_id\n"
            f"ORDER BY ({', '.join(BRONZE_ORDER_BY[table])});"
        )
    return "\n\n".join(statements) + "\n"


def synthetic_application_date(sk_id_curr: int) -> date:
    """Kaggle has no absolute dates: derive a stable, synthetic one from the applicant id."""
    digest = blake2b(str(sk_id_curr).encode(), digest_size=8).digest()
    offset = int.from_bytes(digest, "big") % APPLICATION_WINDOW_DAYS
    return FIRST_APPLICATION_DATE + timedelta(days=offset)
