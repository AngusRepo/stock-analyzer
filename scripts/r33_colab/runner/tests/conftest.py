"""Pytest safety fixtures for `scripts/r33_colab/runner/tests`.

Isolates the shared boot-attempts ledger via `R33_COLAB_BOOT_ATTEMPTS_LEDGER` into each test's
`tmp_path` AND pre-creates the empty ledger file (CR r3 F3 forbids auto-creation in production)
so offline unit tests NEVER read or mutate the real sibling `colab-mining/work/boot_attempts.jsonl`.
"""
from __future__ import annotations

from pathlib import Path
import pytest


@pytest.fixture(autouse=True)
def _isolate_boot_attempts_ledger(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    ledger = tmp_path / "_test_boot_attempts.jsonl"
    ledger.write_text("", encoding="utf-8")
    monkeypatch.setenv("R33_COLAB_BOOT_ATTEMPTS_LEDGER", str(ledger))
    return ledger
