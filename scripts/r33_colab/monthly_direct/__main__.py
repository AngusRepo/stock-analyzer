"""Module entrypoint for `python -m scripts.r33_colab.monthly_direct`."""
from __future__ import annotations

import sys

from .cli import main

if __name__ == "__main__":
    raise SystemExit(main())
