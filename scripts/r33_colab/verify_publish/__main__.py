"""Allow `python -m scripts.r33_colab.verify_publish` invocation."""
from __future__ import annotations

import sys

from .cli import run_cli

if __name__ == "__main__":
    raise SystemExit(run_cli())
