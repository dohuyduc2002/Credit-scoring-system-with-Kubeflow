"""Read the evidence for one applicant through the gateway, so it never depends on model output."""

import re
import time

from ai_platform.agents.mcp_call import call_tools
from ai_platform.agents.rag.chunking import CHUNK_ID_PATTERN

QUERIES = {
    "new_overdue": "overdue amount at the credit bureau",
    "severe_delinquency": "severe delinquency and days past due",
    None: "affordability, bureau history and manual review",
}
# What the online store shows once the stream has delivered the change behind a risk alert. A
# delinquency status is no model feature, so there only the credit it belongs to must be visible.
SHOWS_ALERT = {
    "new_overdue": lambda features: features["bureau_overdue_sum"] > 0,
    "severe_delinquency": lambda features: features["bureau_loan_count"] > 0,
}


class ApplicantNotFound(Exception):
    pass


class ToolsUnavailable(Exception):
    pass


class EvidenceSource:
    def __init__(
        self, mcp_url: str, key: str, timeout: float = 20, fresh_attempts: int = 4, fresh_delay: float = 5
    ) -> None:
        self.fresh_attempts = fresh_attempts
        self.fresh_delay = fresh_delay
        self.mcp_url = mcp_url
        self.key = key
        self.timeout = timeout

    def _call(self, calls: list[tuple[str, dict]]) -> list[dict]:
        try:
            return call_tools(self.mcp_url, self.key, calls, self.timeout)
        except Exception as error:  # the MCP client raises exception groups for transport failures
            raise ToolsUnavailable("the tool gateway did not answer") from error

    def collect(self, sk_id_curr: int, rule: str | None) -> dict:
        """A rule means a stream alert started the review: the features must already show what it reported.

        If the online store still does not after a few tries, the evidence is marked stale.
        """
        arguments = {"sk_id_curr": sk_id_curr}
        for attempt in range(1, self.fresh_attempts + 1):
            features = self._checked(("feature_lookup", arguments))[0]
            stale = rule is not None and not SHOWS_ALERT[rule](features["features"])
            if not stale or attempt == self.fresh_attempts:
                break
            time.sleep(self.fresh_delay)
        score, policy = self._checked(
            ("credit_scoring", arguments), ("knowledge_search", {"query": QUERIES[rule]})
        )
        return {
            "features": features,
            "stale": stale,
            "score": score,
            "corpus_revision": policy["corpus_revision"],
            "passages": policy["results"],
        }

    def _checked(self, *calls: tuple[str, dict]) -> list[dict]:
        results = self._call(list(calls))
        for (name, arguments), result in zip(calls, results, strict=True):
            if error := result.get("error"):
                if error["code"] == "not_found" and "sk_id_curr" in arguments:
                    raise ApplicantNotFound(f"no applicant {arguments['sk_id_curr']}")
                raise ToolsUnavailable(f"{name}: {error['code']}: {error['message']}")
        return results

    def passages(self, chunk_ids: list[str]) -> dict[str, dict]:
        """The chunks that exist among `chunk_ids`."""
        # An id the corpus could never hold is not looked up, so any other tool error means an outage.
        wanted = [chunk_id for chunk_id in chunk_ids if re.match(CHUNK_ID_PATTERN, chunk_id)]
        if not wanted:
            return {}
        results = self._call([("chunk_lookup", {"chunk_id": chunk_id}) for chunk_id in wanted])
        found = {}
        for chunk_id, result in zip(wanted, results, strict=True):
            error = result.get("error")
            if error is None:
                found[chunk_id] = result
            elif error["code"] != "not_found":
                raise ToolsUnavailable(f"chunk_lookup: {error['code']}: {error['message']}")
        return found
