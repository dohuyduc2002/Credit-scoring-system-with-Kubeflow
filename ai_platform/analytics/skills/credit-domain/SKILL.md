---
name: credit-domain
description: What the portfolio metrics mean and the limits of this data.
applies_to: [why, who, how_much, compare, monitor]
required_roles: []
version: "1.0"
---
- One record is a credit application. application_count counts applications, total_credit_amount sums the
  amount applied for (not disbursed or outstanding), avg_credit_amount is their ratio, and
  avg_credit_income_ratio is the mean of credit divided by income.
- default_rate is the share of labelled applications that defaulted. Unlabelled applications are not in it,
  so a recent or unlabelled slice can have few outcomes.
- late_payment_rate is the share of paid instalments paid after the due date; its time axis is the due date,
  not the application date.
- application_date is synthetic (derived from the applicant id). Trends over it demonstrate the pipeline and
  say nothing about real history.
- Gender is not available in analytics and must not be asked for or inferred.
- Groups under the reporting minimum are suppressed, so parts can sum to less than the total.
