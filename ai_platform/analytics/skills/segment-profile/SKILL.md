---
name: segment-profile
description: Which segments stand out on a metric and how large they are. For who and compare questions.
applies_to: [who, compare]
required_roles: [metric, segment]
version: "1.0"
---
1. One step per categorical dimension worth testing (two or three, not all of them): the metric by that
   dimension, over one window.
2. Compare each segment with the overall value (rates) or with its share of the total (amounts and counts).

A segment stands out only with enough records and a gap at or above the minimum effect. A small segment with
an extreme rate is a lead to check, not a finding. Differences between segments do not show that the segment
attribute causes anything.
