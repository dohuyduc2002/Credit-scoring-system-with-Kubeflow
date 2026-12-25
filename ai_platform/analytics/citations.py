"""Every number a model writes must cite a result cell or a retrieved passage, and match it."""

import re

CITATION = re.compile(r"\[(S\d{2}):([rd]\d+)\.([a-z_][a-z0-9_]*)\]", re.I)
CELL = re.compile(r"^\[?(S\d{2}):([rd]\d+)\.([a-z_][a-z0-9_]*)\]?$", re.I)
PASSAGE = re.compile(r"\[(C\d+)\]", re.I)
QUOTE = re.compile(r'"([^"\n]+)"|“([^”\n]+)”')
SENTENCE = re.compile(r"[.;!?]\s+")
# A passage explains or defines. These words report what the portfolio did, which only a cell can show.
MOVED = re.compile(
    r"\b(?:rose|risen|fell|fallen|increased|decreased|declined|dropped|grew|grown|doubled|halved|climbed)\b",
    re.I,
)
MEASURED = re.compile(r"\b(?:was|were|stood at|reached|last (?:month|quarter|year))\b", re.I)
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


def _normal(text: str) -> str:
    """Whitespace and case do not count, as in the `grounded` test of dbt_context_engineering."""
    return " ".join(text.split()).casefold()


def _value(number: str, unit: str) -> float:
    value = float(number.replace(",", "").replace("−", "-")) * SCALE.get(unit.strip().lower(), 1)
    unit = unit.strip().lower()
    return value / 100 if unit in ("%", "percent", "pp") or unit.startswith("percentage") else value


def _occurs(number: str, unit: str, passage: dict) -> bool:
    stated = _value(number, unit)
    return any(
        abs(stated - _value(found[1], found[2] or "")) <= 1e-9 * max(1, abs(stated))
        for found in NUMBER.finditer(passage["text"])
    )


def _sentences(text: str):
    """(start, end) of each sentence."""
    start = 0
    for stop in SENTENCE.finditer(text):
        yield start, stop.end()
        start = stop.end()
    yield start, len(text)


def _check_quotes(text: str, passages: dict, labels: set[str]) -> tuple[str, list[str]]:
    """A quote beside a passage citation is verbatim there. Returns the text with good quotes blanked."""
    refs = list(PASSAGE.finditer(text))
    errors, verified = [], []
    for quote in QUOTE.finditer(text):
        said = quote[1] or quote[2]
        words = _normal(said).rstrip(".,")
        if not refs or said in labels:
            continue
        ref = next((r for r in refs if r.start() >= quote.end()), refs[-1])
        source = passages.get(ref[1].upper())
        if source is None:
            continue
        if words and words in _normal(source["text"]):
            verified.append(quote.span())
        else:
            errors.append(f"the quote {quote[0]} is not verbatim in {ref[0]}")
    for start, end in reversed(verified):
        text = text[:start] + "\x01" * (end - start) + text[end:]
    return text, errors


def _check_claims(original: str, masked: str) -> list[str]:
    """A passage never shows a movement or a measurement of the portfolio."""
    errors = []
    for start, end in _sentences(masked):
        refs = list(PASSAGE.finditer(masked, start, end))
        if not refs:
            continue
        spans = [(start, end)]
        cells = list(CITATION.finditer(masked, start, end))
        if cells:
            # With cells in the same sentence, look at the words that lead to each passage citation.
            edges = [start, *(c.end() for c in [*cells, *refs])]
            spans = [(max(e for e in edges if e <= r.start()), r.end()) for r in refs]
        for low, high in spans:
            said = PASSAGE.sub(" ", masked[low:high])
            figure = re.search(r"\d", PASSAGE.sub(" ", original[low:high]))
            dated = MEASURED.search(said) or PERIOD.search(said) or MONTH_YEAR.search(said)
            if MOVED.search(said) or (figure and dated):
                errors.append("a passage cannot show what the portfolio did; cite a metric cell")
    return errors


def cited_passages(texts, passages: list[dict]) -> list[dict]:
    """The retrieved passages that the texts cite, for the analyst to check."""
    used = {ref.upper() for text in texts for ref in PASSAGE.findall(text)}
    keys = ("id", "title", "source_type", "citation_url")
    return [{key: p[key] for key in keys} for p in passages if p["id"] in used]


def known_periods(results: dict) -> set[str]:
    out = set()
    for evidence in results.values():
        for item in [*evidence.get("rows", []), *evidence.get("derived", [])]:
            for value in item.values():
                for found in value if isinstance(value, list) else [value]:
                    if isinstance(found, str) and (match := PERIOD.search(found)):
                        out.add(f"{match[1]}-{match[2]}")
    return out


def check_text(text: str, results: dict, passages: list[dict] | None = None) -> list[str]:
    """Problems with the numbers, citations and wording of one sentence or paragraph."""
    by_id = {p["id"]: p for p in passages or []}
    errors = []
    if found := CAUSAL.search(text):
        errors.append(f"{found[0]!r} claims a cause; describe what moved together instead")
    errors += [f"[{r}] is not a retrieved passage" for r in PASSAGE.findall(text) if r.upper() not in by_id]
    # Segment names such as "Band 3" hold digits that are not measurements.
    labels = {
        value
        for evidence in results.values()
        for item in [*evidence.get("rows", []), *evidence.get("derived", [])]
        for key, value in item.items()
        if key != "id" and isinstance(value, str) and LABEL.match(value) and re.search(r"[^\W\d]", value)
    }
    original = text
    text, misquoted = _check_quotes(original, by_id, labels)
    errors += misquoted + _check_claims(original, text)
    periods = known_periods(results)
    years = {period[:4] for period in periods}

    def drop_period(match: re.Match) -> str:
        return " " if f"{match[1]}-{match[2]}" in periods else match[0]

    body = PERIOD.sub(drop_period, text)
    body = MONTH_YEAR.sub(lambda m: " " if m[1] in years else m[0], body)
    for label in sorted(labels, key=len, reverse=True):
        body = re.sub(rf"(?<![\w:.]){re.escape(label)}(?![\w:])", " ", body)
    citations = list(CITATION.finditer(body))
    for citation in citations:
        try:
            cell(results, *citation.groups())
        except KeyError:
            errors.append(f"{citation[0]} is not a result cell")
    masked = CITATION.sub(lambda m: "\0" * len(m[0]), body)
    masked = PASSAGE.sub(lambda m: "\0" * len(m[0]), masked)
    refs = list(PASSAGE.finditer(body))
    for number in NUMBER.finditer(masked):
        raw, unit = number[1], number[2] or ""
        start, end = next(s for s in _sentences(masked) if s[0] <= number.start() < s[1])
        here = [r for r in refs if start <= r.start() < end]
        if here and not any(start <= c.start() < end for c in citations):
            # A claim that cites only passages: the number is in one of them.
            if not any(_occurs(raw, unit, by_id[r[1].upper()]) for r in here if r[1].upper() in by_id):
                errors.append(f"the number {raw}{unit} is not in the cited passage")
            continue
        after = sorted((c for c in [*citations, *refs] if c.start() >= number.end()), key=re.Match.start)
        between = masked[number.end() : after[0].start()] if after else ""
        if not after or len(between) > 40 or re.search(r"\d|[.;!?]\s", between):
            errors.append(f"the number {raw}{unit} has no citation right after it")
            continue
        if after[0].re is PASSAGE:
            source = by_id.get(after[0][1].upper())
            if source and not _occurs(raw, unit, source):
                errors.append(f"the number {raw}{unit} is not in the cited passage {after[0][0]}")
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
