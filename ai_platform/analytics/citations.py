"""Every number a model writes must cite a result cell, and match it."""

import re

CITATION = re.compile(r"\[(S\d{2}):([rd]\d+)\.([a-z_][a-z0-9_]*)\]", re.I)
CELL = re.compile(r"^\[?(S\d{2}):([rd]\d+)\.([a-z_][a-z0-9_]*)\]?$", re.I)
NUMBER = re.compile(
    r"(?<![\w.])([-+−]?\d{1,3}(?:,\d{3})+(?:\.\d+)?|[-+−]?\d+(?:\.\d+)?)"
    r"(\s*(?:%|percentage points?|percent|pp\b|thousand\b|million\b|billion\b|bn\b|k\b|m\b))?",
    re.I,
)
PERIOD = re.compile(r"\b(\d{4})-(\d{2})(?:-\d{2})?\b")
MONTH_YEAR = re.compile(
    r"\b(?:january|february|march|april|may|june|july|august|september|october|november|december|q[1-4])"
    r"\s+(\d{4})\b",
    re.I,
)
CAUSAL = re.compile(
    r"\b(?:cause[sd]?|causing|causal(?:ly)?|because|due to|owing to|leads? to|led to|results? in|resulted in|"
    r"thanks to|as a result of|responsible for|explains?|explained by)\b",
    re.I,
)
DOWN = re.compile(
    r"\b(?:fell|fall\w*|decreas\w*|declin\w*|drop\w*|down|lower|reduc\w*|shr[au]nk\w*|less)\b", re.I
)
# Data values that may appear verbatim in a sentence without counting as numbers.
LABEL = re.compile(r"^[\w \-/&.,()+:]{1,40}$")
SCALE = {"thousand": 1e3, "k": 1e3, "million": 1e6, "m": 1e6, "billion": 1e9, "bn": 1e9}


def cell(results: dict, step: str, row: str, column: str):
    """The row and value a citation points at; KeyError when there is no such cell."""
    evidence = results[step.upper()]
    for item in [*evidence.get("rows", []), *evidence.get("derived", [])]:
        if item["id"] == row.lower():
            return item, item[column]
    raise KeyError(row)


def _matches(text: str, unit: str, value: float, lowered: bool) -> bool:
    number = text.replace(",", "").replace("−", "-")
    decimals = len(number.partition(".")[2])
    stated = float(number)
    unit = unit.strip().lower()
    if unit in ("%", "percent", "pp") or unit.startswith("percentage"):
        value *= 100
    scale = SCALE.get(unit, 1)
    slack = 0.5 * 10**-decimals * (1 + 1e-9)
    if abs(stated - value / scale) <= slack:
        return True
    # "fell by 2.1" states a negative change without its sign.
    return lowered and value < 0 and number[0] not in "+-" and abs(stated + value / scale) <= slack


def known_periods(results: dict) -> set[str]:
    out = set()
    for evidence in results.values():
        for item in [*evidence.get("rows", []), *evidence.get("derived", [])]:
            for value in item.values():
                for found in value if isinstance(value, list) else [value]:
                    if isinstance(found, str) and (match := PERIOD.search(found)):
                        out.add(f"{match[1]}-{match[2]}")
    return out


def check_text(text: str, results: dict) -> list[str]:
    """Problems with the numbers, citations and wording of one sentence or paragraph."""
    errors = []
    if found := CAUSAL.search(text):
        errors.append(f"{found[0]!r} claims a cause; describe what moved together instead")
    periods = known_periods(results)
    years = {period[:4] for period in periods}

    def drop_period(match: re.Match) -> str:
        return " " if f"{match[1]}-{match[2]}" in periods else match[0]

    body = PERIOD.sub(drop_period, text)
    body = MONTH_YEAR.sub(lambda m: " " if m[1] in years else m[0], body)
    # Segment names such as "Band 3" hold digits that are not measurements.
    labels = {
        value
        for evidence in results.values()
        for item in [*evidence.get("rows", []), *evidence.get("derived", [])]
        for key, value in item.items()
        if key != "id" and isinstance(value, str) and LABEL.match(value) and re.search(r"[^\W\d]", value)
    }
    for label in sorted(labels, key=len, reverse=True):
        body = re.sub(rf"(?<![\w:.]){re.escape(label)}(?![\w:])", " ", body)
    citations = list(CITATION.finditer(body))
    for citation in citations:
        try:
            cell(results, *citation.groups())
        except KeyError:
            errors.append(f"{citation[0]} is not a result cell")
    masked = CITATION.sub(lambda m: "\0" * len(m[0]), body)
    for number in NUMBER.finditer(masked):
        raw, unit = number[1], number[2] or ""
        after = [c for c in citations if c.start() >= number.end()]
        between = masked[number.end() : after[0].start()] if after else ""
        if not after or len(between) > 40 or re.search(r"\d|[.;!?]\s", between):
            errors.append(f"the number {raw}{unit} has no citation right after it")
            continue
        try:
            _, value = cell(results, *after[0].groups())
        except KeyError:
            continue
        sentence = re.split(r"[.;!?]\s", masked[: number.start()])[-1]
        if not isinstance(value, int | float) or isinstance(value, bool):
            errors.append(f"{after[0][0]} is not a number")
        elif not _matches(raw, unit, value, bool(DOWN.search(sentence))):
            errors.append(f"the number {raw}{unit} does not match {after[0][0]} = {value}")
    return errors
