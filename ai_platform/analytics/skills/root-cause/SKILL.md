---
name: root-cause
description: Why a metric changed between two periods, by confirming, isolating and decomposing the change.
applies_to: [why]
required_roles: [metric, time, segment, volume]
version: "1.0"
---
1. Confirm: the metric by month, to check that the change exists between complete periods.
2. Isolate and decompose: the metric by month and one categorical dimension, one step per candidate (at most
   three). Code splits a change in a rate into a mix effect (volume moved between segments) and a rate effect
   (the rate moved inside a segment), and ranks segments by contribution.
3. If one segment dominates, one filtered step inside it by a second dimension.

If the change is below the minimum effect, say that there is nothing to explain. The result locates a change;
it does not prove why it happened, so never word it as a cause.
