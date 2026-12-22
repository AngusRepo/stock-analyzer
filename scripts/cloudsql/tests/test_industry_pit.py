#!/usr/bin/env python3
"""CI entrypoint for Card #895 (PR-A) offline PIT industry tests (`controller-1` shard).

`ci/run_suite.sh` discovers `scripts/cloudsql/tests/test_*.py` (maxdepth 1, excluding `*_live.py`).
This thin wrapper loads the offline unit/mutation/hygiene/optional-local-parity test classes
from `scripts/cloudsql/industry_pit/tests/test_industry_pit.py` without module-name collision.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path
import sys

_TARGET = Path(__file__).resolve().parents[1] / "industry_pit" / "tests" / "test_industry_pit.py"
_SPEC = importlib.util.spec_from_file_location("_industry_pit_offline_suite", _TARGET)
assert _SPEC is not None and _SPEC.loader is not None
_MOD = importlib.util.module_from_spec(_SPEC)
sys.modules["_industry_pit_offline_suite"] = _MOD
_SPEC.loader.exec_module(_MOD)

TestIndustryPitMutations = _MOD.TestIndustryPitMutations
TestIndustryPitRules = _MOD.TestIndustryPitRules
TestLoaderAndParquetExportOffline = _MOD.TestLoaderAndParquetExportOffline
TestLocalFinlabCacheParity = _MOD.TestLocalFinlabCacheParity
TestStaticHygieneZeroExchangeRequests = _MOD.TestStaticHygieneZeroExchangeRequests
