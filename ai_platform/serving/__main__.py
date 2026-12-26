"""python -m ai_platform.serving --model_name credit-scorer --model_uri <dir|models:/...>"""

import argparse
import os

from kserve import ModelServer, model_server

from ai_platform.ml.contract import load_contract
from ai_platform.serving.model import CreditScorer
from ai_platform.serving.telemetry import setup_tracing


def main() -> None:
    parser = argparse.ArgumentParser(parents=[model_server.parser], conflict_handler="resolve")
    parser.add_argument("--model_uri", default=os.getenv("MODEL_URI", "/mnt/models"))
    args, _ = parser.parse_known_args()
    setup_tracing("credit-scorer")
    model = CreditScorer(args.model_name, args.model_uri, load_contract())
    model.load()
    ModelServer(enable_grpc=False).start([model])


if __name__ == "__main__":
    main()
