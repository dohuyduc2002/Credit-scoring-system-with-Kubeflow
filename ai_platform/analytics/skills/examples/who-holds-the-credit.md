# Example: which income types hold most of the credit applied for?

- scope: who; metric total_credit_amount; dimension application__name_income_type.
- hypotheses: H1 the three largest income types hold most of the amount (concentration). H2 average credit
  differs between income types (segment-profile).
- plan: total_credit_amount by application__name_income_type; avg_credit_amount by the same dimension.
- reading: the concentration row against an equal split; segment rows against the overall average, ignoring
  groups under the minimum size.
- answer: shares with their citations, small groups named as limitations, no lending advice about individuals.
