"""Module entrypoint for ``python -m scripts.r33_colab.poller``."""
from __future__ import annotations

from .poller import main

if __name__ == "__main__":
    raise SystemExit(main())
