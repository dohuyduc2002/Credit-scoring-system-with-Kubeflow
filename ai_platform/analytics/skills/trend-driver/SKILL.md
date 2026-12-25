---
name: trend-driver
description: How a metric moved over time and which single split moved most. Cheap; for how much and compare questions.
applies_to: [how_much, compare, monitor]
required_roles: [metric, time]
version: "1.0"
---
1. One step: the metric by metric_time at month grain (quarter for long ranges) over the window asked about.
2. If a driver is asked for, one more step: the same metric by month and one categorical dimension.
3. Stop there. Judge on the change between the last two complete periods.

Support needs a change at or above the minimum effect between complete periods. A movement inside an
incomplete period is not a trend.
