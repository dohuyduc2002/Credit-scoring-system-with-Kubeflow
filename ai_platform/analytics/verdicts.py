"""Code's limits on what the analyst may conclude."""

from ai_platform.analytics.citations import CELL, cell, check_text
from ai_platform.analytics.models import StepReading
from ai_platform.analytics.settings import Policy


def judge(
    reading: StepReading,
    step: dict,
    results: dict,
    metrics: dict[str, str],
    policy: Policy,
    passages: list[dict] | None = None,
) -> list[dict]:
    """One verdict per hypothesis of the step, downgraded where the cited cells cannot carry it."""
    given = {v.hypothesis: v for v in reading.verdicts}
    out = []
    for hypothesis in step["hypotheses"]:
        verdict = given.get(hypothesis)
        if verdict is None:
            out.append(
                {
                    "hypothesis": hypothesis,
                    "step": step["id"],
                    "verdict": "inconclusive",
                    "cells": [],
                    "note": "",
                    "downgraded": "the analyst gave no verdict",
                }
            )
            continue
        cited, rows = [], []
        for text in verdict.cells:
            match = CELL.match(text.strip())
            try:
                row, value = cell(results, *match.groups()) if match else (None, None)
            except KeyError:
                continue
            # An empty cell, such as the change in percent from zero, is no evidence.
            if value is not None:
                cited.append(text.strip().strip("[]"))
                rows.append(row)
        reason = None
        if verdict.verdict != "inconclusive" and not rows:
            reason = "no cell with a value was cited"
        elif verdict.verdict == "support":
            effects = [
                row
                for row in rows
                if row["id"].startswith("d")
                and row.get("effect") is not None
                and row.get("metric") == metrics[hypothesis]
            ]
            if any(row.get("n") is not None and row["n"] < policy.min_group_size for row in rows):
                reason = f"rests on a group under {policy.min_group_size} records"
            elif not effects:
                reason = "cites no computed change or gap of its metric"
            elif not any(row["effect"] >= policy.min_effect for row in effects):
                reason = f"the effect is below {policy.min_effect:.0%}"
            elif all(row.get("n") is None for row in effects):
                reason = "the group size is unknown"
        out.append(
            {
                "hypothesis": hypothesis,
                "step": step["id"],
                "verdict": "inconclusive" if reason else verdict.verdict,
                "cells": cited,
                "note": "" if check_text(verdict.note, results, passages) else verdict.note,
                "downgraded": reason,
            }
        )
    return out


def overall(hypotheses: list[dict], verdicts: list[dict], blocked: list[dict]) -> dict[str, str]:
    out = {}
    for hypothesis in hypotheses:
        found = {v["verdict"] for v in verdicts if v["hypothesis"] == hypothesis["id"]} - {"inconclusive"}
        out[hypothesis["id"]] = found.pop() if len(found) == 1 else "inconclusive"
    return out | {item["hypothesis"]: "blocked" for item in blocked}
