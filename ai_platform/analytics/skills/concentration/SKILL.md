---
name: concentration
description: How much of a volume or exposure sits in the largest segments. For who and monitor questions.
applies_to: [who, monitor]
required_roles: [metric, segment, additive]
version: "1.0"
---
1. One step per dimension: the additive metric (count or amount) by that dimension. Rates cannot be
   concentrated.
2. Code computes the share of the largest groups and compares it with an equal split.
3. To see whether concentration is rising, add month to the grouping and read the change in the large groups.

The dimensions describe applicants, not single borrowers: this measures segment concentration, not exposure to
one name.
