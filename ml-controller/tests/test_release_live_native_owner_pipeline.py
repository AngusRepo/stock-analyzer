"""The live native owner is rebuilt from the live tree's own pipeline list (train-20261219-ng, #724)."""
from __future__ import annotations

from pathlib import Path
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'tools' / 'release'))
sys.path.insert(0, str(ROOT / 'tools'))

from release_admission import live_native_pipeline_names  # noqa: E402

SANDBOX = ROOT / 'ml-controller' / 'services' / 'native_paper_sandbox.py'


def _src(names: tuple[str, ...]) -> bytes:
    body = ', '.join(repr(n) for n in names)
    return (
        "def native_execution_identity(runner=None):\n"
        "    return digest({'bundle': 1, 'pipeline': {name: h(name) for name in (" + body + ")}})\n"
    ).encode()


def test_parses_members_in_order():
    assert live_native_pipeline_names(_src(('b.py', 'a.py', 'c.py'))) == ('b.py', 'a.py', 'c.py')


def test_removed_members_stay_in_the_live_list():
    live = live_native_pipeline_names(_src(('a.py', 'debate_service.py', 'b.py')))
    release = live_native_pipeline_names(_src(('a.py', 'b.py')))
    assert 'debate_service.py' in live and 'debate_service.py' not in release


def test_unparseable_source_fails_closed():
    with pytest.raises(RuntimeError, match='live_native_pipeline_names_unparseable'):
        live_native_pipeline_names(b"def native_execution_identity(runner=None):\n    return 'x'\n")
    with pytest.raises(RuntimeError, match='live_native_pipeline_names_unparseable'):
        live_native_pipeline_names(_src(()).replace(b'for name in ()', b'for name in (PIPE,)'))


def test_matches_the_real_sandbox_identity_members():
    names = live_native_pipeline_names(SANDBOX.read_bytes())
    assert len(names) == len(set(names)) and len(names) >= 30
    assert 'paired_nav_journal.py' in names
    for name in names:
        assert (SANDBOX.parent / name).is_file(), name
