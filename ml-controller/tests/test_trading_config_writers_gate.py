"""Card #1032 CI gate: fail red whenever a new trading:config switch/field lacks an official write tool."""
from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
import sys

import pytest

REPO = Path(__file__).resolve().parents[2]
if str(REPO / 'tools') not in sys.path:
    sys.path.insert(0, str(REPO / 'tools'))

import check_trading_config_writers as audit  # noqa: E402


def test_live_repo_trading_config_writers_gate_passes():
    report = audit.audit_trading_config_writers(repo=REPO)
    assert report['new_unwritable'] == [], f"New unwritable trading:config fields: {report['new_unwritable']}"
    assert report['stale_legacy'] == [], f"Stale LEGACY_UNWRITABLE_TRADING_CONFIG_FIELDS entries: {report['stale_legacy']}"
    assert report['phantom_written_by'] == [], f"Manifest written_by claims lacking real code writer: {report['phantom_written_by']}"
    assert report['passed'] is True
    assert report['counts']['unwritable'] == len(audit.LEGACY_UNWRITABLE_TRADING_CONFIG_FIELDS)
    assert audit.main(['--check']) == 0


def test_official_writers_include_card_1031_and_card_1032_switches():
    writers = audit.discover_official_writers(repo=REPO)
    assert 'l4Distribution.sealedExecution.covariance_estimator' in writers
    assert 'prepare-covariance-estimator' in writers['l4Distribution.sealedExecution.covariance_estimator']['tool']
    assert 'delistingAutoSell' in writers
    assert 'delistingAutoSell.enabled' in writers
    assert 'prepare-delisting-auto-sell' in writers['delistingAutoSell.enabled']['tool']


def test_new_manifest_switch_without_write_tool_fails_ci_red(tmp_path):
    manifest = json.loads((REPO / 'config/kv/manifest.json').read_text(encoding='utf-8'))
    manifest['keys']['trading:config']['fields']['emergencyStopSwitch.enabled'] = {
        'owner': 'trading:config',
        'type': 'boolean',
        'optional': True,
        'optuna': False,
        'note': 'new switch without write tool',
    }
    manifest_file = tmp_path / 'manifest.json'
    manifest_file.write_text(json.dumps(manifest), encoding='utf-8')
    report = audit.audit_trading_config_writers(repo=REPO, manifest_path=manifest_file)
    assert report['passed'] is False
    assert report['new_unwritable'] == ['emergencyStopSwitch.enabled']


def test_new_trading_config_ts_optional_switch_without_write_tool_fails_ci_red(tmp_path):
    ts_text = (REPO / 'worker/src/lib/tradingConfig.ts').read_text(encoding='utf-8')
    injected = ts_text.replace(
        '  mlTraining?: MlTrainingConfig\n',
        '  mlTraining?: MlTrainingConfig\n  brandNewKillSwitch?: { enabled?: boolean }\n',
        1,
    )
    assert injected != ts_text
    ts_file = tmp_path / 'tradingConfig.ts'
    ts_file.write_text(injected, encoding='utf-8')
    report = audit.audit_trading_config_writers(repo=REPO, ts_path=ts_file)
    assert report['passed'] is False
    assert report['new_unwritable'] == ['brandNewKillSwitch']


@pytest.mark.parametrize('anchor,added,expected', [
    ('  mlTraining?: MlTrainingConfig\n', '  newKill: boolean\n', 'newKill'),
    ('    liquidityPoolMedianRatio?: number\n', '    newGateEnabled?: boolean\n',
     'alphaFramework.riskOverlay.newGateEnabled'),
    ('export interface SwingEntryConfig {\n', '  newSub?: boolean\n', 'position.swingEntry.newSub'),
    ('export interface DispositionPrecursorConfig {\n', '  newSub?: boolean\n', 'screener.dispositionPrecursor.newSub'),
])
def test_required_and_named_interface_switches_without_write_tool_fail_ci_red(tmp_path, anchor, added, expected):
    ts_text = (REPO / 'worker/src/lib/tradingConfig.ts').read_text(encoding='utf-8')
    assert anchor in ts_text
    ts_file = tmp_path / 'tradingConfig.ts'
    ts_file.write_text(ts_text.replace(anchor, anchor + added, 1), encoding='utf-8')
    report = audit.audit_trading_config_writers(repo=REPO, ts_path=ts_file)
    assert report['passed'] is False
    assert report['new_unwritable'] == [expected]


def test_new_sealed_execution_key_without_write_tool_fails_ci_red(tmp_path):
    ts_text = (REPO / 'worker/src/lib/tradingConfig.ts').read_text(encoding='utf-8')
    # Anchor on the first key: later switches (e.g. covariance_estimator, PR #1003) append to the tail.
    injected = ts_text.replace(
        "const keys=new Set(['schema_version','rotation_mode','expiry',",
        "const keys=new Set(['unmanaged_future_switch','schema_version','rotation_mode','expiry',",
        1,
    )
    assert injected != ts_text
    ts_file = tmp_path / 'tradingConfig.ts'
    ts_file.write_text(injected, encoding='utf-8')
    report = audit.audit_trading_config_writers(repo=REPO, ts_path=ts_file)
    assert report['passed'] is False
    assert report['new_unwritable'] == ['l4Distribution.sealedExecution.unmanaged_future_switch']


def test_pr_996_and_pr_1003_switches_pass_ci_green_when_present_in_manifest_and_ts(tmp_path):
    """After PR #996 (delistingAutoSell) and PR #1003 (sealedExecution.covariance_estimator) merge,
    the gate stays green because both have code-verified official write tools in this PR."""
    manifest = json.loads((REPO / 'config/kv/manifest.json').read_text(encoding='utf-8'))
    manifest['keys']['trading:config']['fields']['delistingAutoSell.enabled'] = {
        'owner': 'trading:config',
        'type': 'boolean',
        'default': True,
        'optional': True,
        'optuna': False,
    }
    manifest['keys']['trading:config']['fields']['l4Distribution.sealedExecution.covariance_estimator'] = {
        'owner': 'trading:config',
        'type': 'string',
        'optional': True,
        'optuna': False,
    }
    manifest_file = tmp_path / 'manifest.json'
    manifest_file.write_text(json.dumps(manifest), encoding='utf-8')

    ts_text = (REPO / 'worker/src/lib/tradingConfig.ts').read_text(encoding='utf-8')
    ts_text = ts_text.replace(
        '  mlTraining?: MlTrainingConfig\n',
        '  mlTraining?: MlTrainingConfig\n  delistingAutoSell?: DelistingAutoSellConfig\n',
        1,
    ).replace(
        "'minimum_covariance_windows'])",
        "'minimum_covariance_windows','covariance_estimator'])",
        1,
    )
    ts_file = tmp_path / 'tradingConfig.ts'
    ts_file.write_text(ts_text, encoding='utf-8')

    report = audit.audit_trading_config_writers(repo=REPO, manifest_path=manifest_file, ts_path=ts_file)
    assert report['passed'] is True
    assert report['new_unwritable'] == []
    assert report['stale_legacy'] == []
    writable_fields = {item['field'] for item in report['writable']}
    assert 'delistingAutoSell.enabled' in writable_fields
    assert 'l4Distribution.sealedExecution.covariance_estimator' in writable_fields


def test_stale_legacy_allowlist_entry_and_phantom_written_by_fail_ci_red(tmp_path):
    extended = {**deepcopy(audit.LEGACY_UNWRITABLE_TRADING_CONFIG_FIELDS), 'fees.commissionDiscountFactor': 'stale'}
    report = audit.audit_trading_config_writers(repo=REPO, legacy_allowlist=extended)
    assert report['passed'] is False
    assert report['stale_legacy'] == ['fees.commissionDiscountFactor']

    manifest = json.loads((REPO / 'config/kv/manifest.json').read_text(encoding='utf-8'))
    manifest['keys']['trading:config']['fields']['position.l4Rotation']['written_by'] = (
        'tools/activate_l4_policy.py prepare-fake'
    )
    manifest_file = tmp_path / 'manifest.json'
    manifest_file.write_text(json.dumps(manifest), encoding='utf-8')
    report2 = audit.audit_trading_config_writers(repo=REPO, manifest_path=manifest_file)
    assert report2['passed'] is False
    assert len(report2['phantom_written_by']) == 1
    assert report2['phantom_written_by'][0]['field'] == 'position.l4Rotation'


def test_markdown_renderer_lists_all_unwritable_settings():
    report = audit.audit_trading_config_writers(repo=REPO)
    md = audit.render_markdown(report)
    for field in audit.LEGACY_UNWRITABLE_TRADING_CONFIG_FIELDS:
        assert f'`{field}`' in md
