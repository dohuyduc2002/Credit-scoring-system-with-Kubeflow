"""Make the shared helpers and the CI scripts importable (pytest runs in importlib mode)."""

import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
for directory in (HERE, HERE.parents[1] / "infra/jenkins"):
    sys.path.insert(0, str(directory))
