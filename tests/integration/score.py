"""Score with the registered champion, bypassing the scorer and the API (ML environment).

stdin: {"snapshot": directory, "ids": [...]} to score snapshot rows, or {"rows": [features]}.
stdout: {"probabilities": [...], "rows": [features]} in the order asked.
"""

import json
import sys
from pathlib import Path

import mlflow
import pandas as pd

from ai_platform.ml.contract import load_contract

request = json.load(sys.stdin)
contract = load_contract()
if "ids" in request:
    frame = pd.concat(pd.read_parquet(path) for path in Path(request["snapshot"]).glob("*.parquet"))
    frame = frame.set_index(contract.key).loc[request["ids"]]
else:
    frame = pd.DataFrame(request["rows"])
inputs = contract.frame(frame)
model = mlflow.sklearn.load_model("models:/credit-underwriting@champion")
# to_json turns NaN into null.
rows = json.loads(inputs.to_json(orient="records", double_precision=15))
print(json.dumps({"probabilities": model.predict_proba(inputs)[:, 1].tolist(), "rows": rows}))
