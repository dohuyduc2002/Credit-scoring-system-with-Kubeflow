# Model governance (synthetic)

> Synthetic document written for this demonstration project. It is not the policy of any real lender and is not legal advice.

## Model inventory and versions

The credit model is registered as credit-underwriting. Each prediction records the model name and version so that a decision can be reproduced from the logged input features.

## Promotion of a new model

A newly trained model is registered as challenger. It replaces the champion only after evaluation on held out data, a fairness review across applicant groups and approval by the model risk owner.

## Drift monitoring

Feature drift is measured with the population stability index (PSI). A PSI of 0.2 or more on a feature marks it as drifted and opens an investigation. Sustained drift leads to retraining, and retraining alone does not promote a model.

## Performance review

Discrimination and calibration are reviewed when repayment outcomes become available. A material fall against the values recorded at promotion is escalated to the model risk owner.
