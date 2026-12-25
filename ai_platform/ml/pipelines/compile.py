"""Compile the pipeline to the committed YAML.

python -m ai_platform.ml.pipelines.compile
"""

import argparse
from pathlib import Path

from kfp import compiler

from ai_platform.ml.pipelines.pipeline import credit_underwriting_training

COMPILED = Path(__file__).parent / "compiled" / "credit_underwriting_training.yaml"


def compile_pipeline(output: Path = COMPILED) -> Path:
    compiler.Compiler().compile(credit_underwriting_training, str(output))
    return output


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=COMPILED)
    print(compile_pipeline(parser.parse_args().output))


if __name__ == "__main__":
    main()
