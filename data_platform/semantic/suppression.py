"""Small-group suppression.

A group with 1 to MIN_GROUP - 1 records behind any of its metrics is removed. So that it cannot
be worked out again from a total, further groups are removed until, along every group-by
column, what is hidden is at least two groups and MIN_GROUP records. For a running total the
difference between two shown periods is a group too, and is held to the same minimum.

Protection covers one result. Comparing several queries (different filters or date ranges) can
still isolate a few records; that needs query auditing, which this server does not do.
"""

from __future__ import annotations

MIN_GROUP = 5


def _small(count) -> bool:
    return count is not None and 0 < count < MIN_GROUP


def _partitions(rows: list[dict], keys: list[str]) -> list[list[int]]:
    groups: dict[tuple, list[int]] = {}
    for index, row in enumerate(rows):
        groups.setdefault(tuple(row[k] for k in keys), []).append(index)
    return list(groups.values())


def suppressed(
    rows: list[dict],
    group_by: list[str],
    counts: list[str],
    running: list[str],
    time: str | None,
) -> set[int]:
    """Indexes of the rows to remove. `counts` are count columns, `running` those of them that
    are running totals over the `time` column."""
    hidden = {i for i, row in enumerate(rows) if any(_small(row[c]) for c in counts)}
    while True:
        before = len(hidden)
        if time:
            for series in _partitions(rows, [k for k in group_by if k != time]):
                series.sort(key=lambda i: rows[i][time])
                for column in running:
                    last = 0
                    for i in series:
                        if i in hidden or rows[i][column] is None:
                            continue
                        if _small(rows[i][column] - last):
                            hidden.add(i)
                        else:
                            last = rows[i][column]
        for dimension in group_by:
            others = [k for k in group_by if k != dimension]
            for column in counts:
                if dimension == time and column in running:
                    continue
                for group in _partitions(rows, others):
                    gone = [rows[i][column] for i in group if i in hidden and rows[i][column]]
                    if not gone or (len(gone) > 1 and sum(gone) >= MIN_GROUP):
                        continue
                    shown = [i for i in group if i not in hidden and rows[i][column]]
                    if shown:
                        hidden.add(min(shown, key=lambda i: rows[i][column]))
        if len(hidden) == before:
            return hidden
