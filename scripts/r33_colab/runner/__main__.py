"""Module entrypoint for `python3 -m scripts.r33_colab.runner`."""
from __future__ import annotations

import sys

from .cli import main

if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
