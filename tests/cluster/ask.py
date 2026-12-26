"""Ask the deployed coordinator one question, with the review service's own A2A client.

Run inside the credit-review-api pod, which the NetworkPolicy lets reach kagent. Prints the report.
"""

import json
import os
import uuid

from ai_platform.agents.review.a2a import A2AClient

client = A2AClient(os.environ["AGENT_A2A_URL"], "smoke-test", timeout=300)
reply = client.ask(
    str(uuid.uuid4()),
    "What does the credit policy say about the affordability of the monthly instalment?",
)
print(json.dumps(reply.data or {"status": "not_json", "text": reply.text[:2000]}))
