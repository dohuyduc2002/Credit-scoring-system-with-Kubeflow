# Example: why did the default rate change last month?

- scope: why; metrics default_rate, application_count; period is the last complete month in the data.
- hypotheses: H1 the rate changed between the last two complete months (trend-driver). H2 one contract type
  accounts for most of the change (root-cause).
- plan: default_rate by metric_time__month; default_rate by metric_time__month and
  application__name_contract_type.
- reading: the change row decides H1; the contribution rows decide H2, separating mix from rate effect.
- answer: where the change sits, with each figure cited, the synthetic-date and labelled-only limits, and no
  claim about why it happened.
