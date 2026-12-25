---
name: chart-choice
description: Which chart fits which result shape.
applies_to: [why, who, how_much, compare, monitor]
required_roles: []
version: "1.0"
---
- One value: scalar.
- A metric over time: line. Over time split by a category: bar (stacked reads as mix).
- Categories without time, ranked: row. Few categories compared side by side: bar.
- Several metrics or more than two groupings: table.
- At most six cards. Lead with the card that answers the question; leave the profiling step out unless gaps or
  incomplete months matter to the reading.
