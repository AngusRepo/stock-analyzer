"""Unit and contract tests for tools/seed_strategy_governance_kv.py (board#551)."""
from __future__ import annotations

import json
import math
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / 'tools') not in sys.path:
    sys.path.insert(0, str(ROOT / 'tools'))

import seed_strategy_governance_kv as seed  # noqa: E402

APPROVED_BLOCK = {
    'minEvaluableDecisions': 30,
    'minRewardSamples': 30,
    'minMatureDates': 10,
    'minActiveStrategies': 6,
    'maxMonthlyRosterChanges': 4,
}

APPROVED_CLI_ARGS = [
    '--min-evaluable-decisions', '30',
    '--min-reward-samples', '30',
    '--min-mature-dates', '10',
    '--min-active-strategies', '6',
    '--max-monthly-roster-changes', '4',
]

SAMPLE_TRADING_CONFIG_RAW = (
    '{"fees":{"commission":0.001425,"commissionDiscountFactor":0.25},'
    '"position":{"maxPositions":5,"l4SecondWaitingDeadlineFill":true,"zeroFloat":0.0},'
    '"l4Distribution":{"operating_mode":"single_b_tabpack_v1","nullField":null},'
    '"note":"秘密值_DO_NOT_PRINT_987654"}\n'
)


def _sample_merged_config() -> dict:
    return {
        'fees': {'commission': 0.001425, 'commissionDiscountFactor': 0.25},
        'position': {'maxPositions': 5, 'l4SecondWaitingDeadlineFill': True},
        'l4Distribution': {'operating_mode': 'single_b_tabpack_v1'},
    }


def test_load_field_bounds_matches_typescript_source_and_fails_closed_on_corrupt_source(tmp_path):
    bounds = seed.load_field_bounds()
    assert list(bounds.keys()) == [
        'minEvaluableDecisions',
        'minRewardSamples',
        'minMatureDates',
        'minActiveStrategies',
        'maxMonthlyRosterChanges',
    ]
    assert dict(bounds) == {
        'minEvaluableDecisions': (1, 10000),
        'minRewardSamples': (1, 10000),
        'minMatureDates': (1, 250),
        'minActiveStrategies': (1, 26),
        'maxMonthlyRosterChanges': (1, 26),
    }

    tsx = ROOT / 'worker' / 'node_modules' / 'tsx'
    if shutil.which('node') is not None and tsx.exists():
        script = (
            "import('./src/lib/strategyGovernanceConfig.ts').then(n => {"
            "const m = n.STRATEGY_GOVERNANCE_FIELD_BOUNDS ? n : n.default;"
            "console.log(JSON.stringify({keys: m.STRATEGY_GOVERNANCE_ALLOWED_KEYS, bounds: m.STRATEGY_GOVERNANCE_FIELD_BOUNDS}));"
            "})"
        )
        proc = subprocess.run(
            ['node', '--import', 'tsx', '-e', script],
            cwd=ROOT / 'worker',
            capture_output=True,
            text=True,
            timeout=120,
            check=True,
        )
        ts_payload = json.loads(proc.stdout.strip().splitlines()[-1])
        assert list(bounds.keys()) == ts_payload['keys']
        assert {k: {'min': v[0], 'max': v[1]} for k, v in bounds.items()} == ts_payload['bounds']

    broken = tmp_path / 'strategyGovernanceConfig.ts'
    broken.write_text('export const STRATEGY_GOVERNANCE_ALLOWED_KEYS = [] as const\n', encoding='utf-8')
    with pytest.raises(RuntimeError, match='strategy_governance_bounds_unreadable'):
        seed.load_field_bounds(broken)


def test_validate_accepts_approved_and_exact_boundaries():
    bounds = seed.load_field_bounds()
    assert seed.validate_strategy_governance_block(APPROVED_BLOCK, bounds=bounds) == APPROVED_BLOCK
    min_block = {k: lo for k, (lo, _) in bounds.items()}
    max_block = {k: hi for k, (_, hi) in bounds.items()}
    assert seed.validate_strategy_governance_block(min_block, bounds=bounds) == min_block
    assert seed.validate_strategy_governance_block(max_block, bounds=bounds) == max_block


def test_validate_rejects_out_of_range_wrong_type_bool_nan_missing_and_extra():
    bounds = seed.load_field_bounds()

    for bad_root in (None, [], '30', 30, True):
        with pytest.raises(ValueError, match='strategy_governance_config_invalid:strategyGovernance'):
            seed.validate_strategy_governance_block(bad_root, bounds=bounds)

    # Extra unknown key
    with pytest.raises(ValueError, match='strategy_governance_config_invalid:cooldownWeightMode'):
        seed.validate_strategy_governance_block({**APPROVED_BLOCK, 'cooldownWeightMode': 0}, bounds=bounds)

    for field, (lo, hi) in bounds.items():
        # Missing field
        missing = dict(APPROVED_BLOCK)
        del missing[field]
        with pytest.raises(ValueError, match=f'strategy_governance_config_invalid:{field}'):
            seed.validate_strategy_governance_block(missing, bounds=bounds)

        # Out-of-range values
        for oob in (lo - 1, hi + 1, 0, -5):
            with pytest.raises(ValueError, match=f'strategy_governance_config_out_of_range:{field}'):
                seed.validate_strategy_governance_block({**APPROVED_BLOCK, field: oob}, bounds=bounds)

        # Wrong types: bool (subclass of int!), float, NaN, Inf, str, None, dict, list
        for bad_val in (True, False, 1.5, float(lo), math.nan, math.inf, -math.inf, str(lo), None, {}, []):
            with pytest.raises(ValueError, match=f'strategy_governance_config_invalid:{field}'):
                seed.validate_strategy_governance_block({**APPROVED_BLOCK, field: bad_val}, bounds=bounds)


@pytest.mark.parametrize(
    'bad_cli_val',
    ['0', '-1', '10001', '30.0', '1.5', 'true', 'false', 'NaN', 'Infinity', '3_0', ' 30', '30 ', 'abc', ''],
)
def test_cli_rejects_invalid_or_out_of_range_arguments(bad_cli_val):
    parser = seed.build_arg_parser()
    args = parser.parse_args([
        '--min-evaluable-decisions', bad_cli_val,
        '--min-reward-samples', '30',
        '--min-mature-dates', '10',
        '--min-active-strategies', '6',
        '--max-monthly-roster-changes', '4',
    ])
    with pytest.raises(ValueError):
        seed.parse_cli_governance_block(args)


def test_cli_requires_all_five_parameters_with_no_defaults():
    parser = seed.build_arg_parser()
    for omit_idx in range(0, len(APPROVED_CLI_ARGS), 2):
        partial = APPROVED_CLI_ARGS[:omit_idx] + APPROVED_CLI_ARGS[omit_idx + 2:]
        with pytest.raises(SystemExit):
            parser.parse_args(partial)


@pytest.mark.parametrize(
    'existing_value',
    [
        APPROVED_BLOCK,
        {'minMatureDates': 10},  # partial sub-field already present
        {},
        None,
        [],
        30,
        False,
    ],
)
def test_build_seeded_rejects_if_strategy_governance_already_exists(existing_value):
    base = json.loads(SAMPLE_TRADING_CONFIG_RAW)
    base['strategyGovernance'] = existing_value
    raw = json.dumps(base)
    with pytest.raises(RuntimeError, match='^strategy_governance_already_exists$'):
        seed.build_seeded_trading_config_raw(raw, APPROVED_BLOCK)


def test_build_seeded_rejects_duplicate_json_keys_and_non_object_inputs():
    dup_raw = '{"fees":{},"fees":{}}'
    with pytest.raises(ValueError, match='duplicate_json_key:fees'):
        seed.build_seeded_trading_config_raw(dup_raw, APPROVED_BLOCK)

    dup_gov = '{"fees":{},"strategyGovernance":null,"strategyGovernance":null}'
    with pytest.raises(ValueError, match='duplicate_json_key:strategyGovernance'):
        seed.build_seeded_trading_config_raw(dup_gov, APPROVED_BLOCK)

    for bad_raw in ('[]', '"str"', '123', 'null', '', '{invalid'):
        with pytest.raises(ValueError):
            seed.build_seeded_trading_config_raw(bad_raw, APPROVED_BLOCK)


def test_build_seeded_preserves_every_other_field_byte_for_byte():
    before_obj, after_obj, after_raw = seed.build_seeded_trading_config_raw(
        SAMPLE_TRADING_CONFIG_RAW,
        APPROVED_BLOCK,
    )
    # Exact prefix preservation: every single byte of all prior fields (including 0.0 float & Unicode) is untouched.
    expected_prefix = SAMPLE_TRADING_CONFIG_RAW.rstrip()[:-1]
    assert after_raw.startswith(expected_prefix + ',"strategyGovernance":')
    assert after_raw.endswith('}\n')
    assert '"zeroFloat":0.0' in after_raw

    # Exact structural diff: only top-level strategyGovernance was added.
    assert set(after_obj.keys()) - set(before_obj.keys()) == {'strategyGovernance'}
    assert set(before_obj.keys()) - set(after_obj.keys()) == set()
    assert [k for k in after_obj if k != 'strategyGovernance'] == list(before_obj.keys())
    for key, val in before_obj.items():
        assert seed.strict_json_equal(after_obj[key], val)
    assert after_obj['strategyGovernance'] == APPROVED_BLOCK

    # Also works cleanly for an empty JSON object {}
    empty_before, empty_after, empty_raw = seed.build_seeded_trading_config_raw('{}', APPROVED_BLOCK)
    assert empty_before == {}
    assert empty_after == {'strategyGovernance': APPROVED_BLOCK}
    assert json.loads(empty_raw) == {'strategyGovernance': APPROVED_BLOCK}


def test_live_mode_defaults_to_dry_run_and_never_writes_kv(tmp_path):
    put_calls: list[tuple[str, str]] = []
    merged = _sample_merged_config()

    def fake_read_raw(key: str) -> tuple[int, str]:
        assert key == 'trading:config'
        return 200, SAMPLE_TRADING_CONFIG_RAW

    def fake_put_raw(key: str, raw_text: str) -> dict:
        put_calls.append((key, raw_text))
        return {'http_status': 200, 'body': {'success': True}}

    def fake_worker(path: str) -> dict:
        assert path == '/api/admin/config?fresh=1'
        return {'http_status': 200, 'body': merged}

    # Verify CLI default --execute is False
    args = seed.build_arg_parser().parse_args(APPROVED_CLI_ARGS)
    assert args.execute is False

    report = seed.seed_live_kv(
        APPROVED_BLOCK,
        execute=args.execute,
        read_raw=fake_read_raw,
        put_raw=fake_put_raw,
        worker_call=fake_worker,
    )
    assert put_calls == [], 'dry-run must NEVER write to KV'
    assert report['mode'] == 'dry_run'
    assert report['cloud_writes'] == 0
    assert report['readback_verified'] is False
    assert report['other_fields_preserved'] is True
    assert report['strategy_governance'] == APPROVED_BLOCK
    assert '秘密值_DO_NOT_PRINT_987654' not in json.dumps(report, ensure_ascii=False)


def test_live_mode_execute_writes_once_verifies_eventual_readback_and_merged_invariance(tmp_path):
    kv_store = {'trading:config': SAMPLE_TRADING_CONFIG_RAW}
    put_calls: list[tuple[str, str]] = []
    stale_reads_remaining = {'count': 1}  # Simulate 1 stale KV edge-cache read after PUT
    merged = _sample_merged_config()
    sleeps: list[float] = []
    now = {'t': 0.0}

    def fake_clock() -> float:
        return now['t']

    def fake_sleep(sec: float) -> None:
        sleeps.append(sec)
        now['t'] += sec

    def fake_read_raw(key: str) -> tuple[int, str]:
        if put_calls and stale_reads_remaining['count'] > 0:
            stale_reads_remaining['count'] -= 1
            return 200, SAMPLE_TRADING_CONFIG_RAW
        return 200, kv_store[key]

    def fake_put_raw(key: str, raw_text: str) -> dict:
        put_calls.append((key, raw_text))
        kv_store[key] = raw_text
        return {'http_status': 200, 'body': {'success': True}}

    def fake_worker(path: str) -> dict:
        assert path == '/api/admin/config?fresh=1'
        return {'http_status': 200, 'body': merged}

    out_dir = tmp_path / 'private-artifacts'
    report = seed.seed_live_kv(
        APPROVED_BLOCK,
        execute=True,
        out_dir=out_dir,
        read_raw=fake_read_raw,
        put_raw=fake_put_raw,
        worker_call=fake_worker,
        clock=fake_clock,
        sleep=fake_sleep,
    )

    assert len(put_calls) == 1
    assert put_calls[0][0] == 'trading:config'
    assert report['mode'] == 'execute'
    assert report['cloud_writes'] == 1
    assert report['readback_verified'] is True
    assert report['merged_config_unchanged'] is True
    assert report['merged_before_sha256'] == report['merged_after_sha256']
    assert sleeps == [seed.KV_READBACK_INTERVAL_SECONDS]
    assert '秘密值_DO_NOT_PRINT_987654' not in json.dumps(report, ensure_ascii=False)

    # Verify backup & candidate files exist with 0600 permissions and exact contents
    before_file = Path(report['backup_file'])
    after_file = Path(report['candidate_file'])
    assert before_file.read_text(encoding='utf-8') == SAMPLE_TRADING_CONFIG_RAW
    assert after_file.read_text(encoding='utf-8') == kv_store['trading:config']
    if sys.platform != 'win32':
        assert stat.S_IMODE(os.stat(before_file).st_mode) == 0o600
        assert stat.S_IMODE(os.stat(after_file).st_mode) == 0o600

    # Running a second time against the already-seeded KV MUST fail closed with zero additional PUTs
    with pytest.raises(RuntimeError, match='^strategy_governance_already_exists$'):
        seed.seed_live_kv(
            APPROVED_BLOCK,
            execute=True,
            read_raw=lambda k: (200, kv_store[k]),
            put_raw=fake_put_raw,
            worker_call=fake_worker,
        )
    assert len(put_calls) == 1


def test_live_mode_execute_aborts_before_write_if_kv_drifts_or_post_merged_changes():
    # 1) Optimistic concurrency drift between initial read and pre-PUT recheck -> 0 writes!
    reads = {'n': 0}
    put_calls: list[tuple[str, str]] = []

    def drifting_read(_key: str) -> tuple[int, str]:
        reads['n'] += 1
        if reads['n'] == 1:
            return 200, SAMPLE_TRADING_CONFIG_RAW
        return 200, SAMPLE_TRADING_CONFIG_RAW.replace('0.25', '0.30')

    with pytest.raises(RuntimeError, match='^production_config_changed_before_write:trading:config$'):
        seed.seed_live_kv(
            APPROVED_BLOCK,
            execute=True,
            read_raw=drifting_read,
            put_raw=lambda k, v: (put_calls.append((k, v)) or {'http_status': 200, 'body': {'success': True}}),
            worker_call=lambda _p: {'http_status': 200, 'body': _sample_merged_config()},
        )
    assert put_calls == []

    # 2) Post-write Worker merged config drift -> raises merged_config_changed_after_seed
    kv_store = {'trading:config': SAMPLE_TRADING_CONFIG_RAW}
    worker_calls = {'n': 0}

    def drifting_worker(_path: str) -> dict:
        worker_calls['n'] += 1
        cfg = _sample_merged_config()
        if worker_calls['n'] > 1:
            cfg['position']['maxPositions'] = 99
        return {'http_status': 200, 'body': cfg}

    with pytest.raises(RuntimeError, match='^merged_config_changed_after_seed$'):
        seed.seed_live_kv(
            APPROVED_BLOCK,
            execute=True,
            read_raw=lambda k: (200, kv_store[k]),
            put_raw=lambda k, v: (kv_store.__setitem__(k, v) or {'http_status': 200, 'body': {'success': True}}),
            worker_call=drifting_worker,
        )


def test_offline_cli_dry_run_default_and_execute_writes_0600_without_leaking_values(tmp_path):
    src = tmp_path / 'before.json'
    dst = tmp_path / 'after.json'
    src.write_text(SAMPLE_TRADING_CONFIG_RAW, encoding='utf-8')

    # Default dry-run: exit 0, never creates dst, never prints raw KV secret
    dry = subprocess.run(
        [
            sys.executable,
            str(ROOT / 'tools' / 'seed_strategy_governance_kv.py'),
            '--input-file', str(src),
            '--output-file', str(dst),
            *APPROVED_CLI_ARGS,
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert dry.returncode == 0, dry.stderr
    assert not dst.exists(), 'dry-run must not write --output-file'
    assert '秘密值_DO_NOT_PRINT_987654' not in dry.stdout
    dry_report = json.loads(dry.stdout)
    assert dry_report['mode'] == 'dry_run'
    assert dry_report['cloud_writes'] == 0
    assert dry_report['file_writes'] == 0

    # With --execute: writes dst with 0600 permissions and preserves all other fields
    exe = subprocess.run(
        [
            sys.executable,
            str(ROOT / 'tools' / 'seed_strategy_governance_kv.py'),
            '--input-file', str(src),
            '--output-file', str(dst),
            *APPROVED_CLI_ARGS,
            '--execute',
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert exe.returncode == 0, exe.stderr
    assert dst.exists()
    if sys.platform != 'win32':
        assert stat.S_IMODE(os.stat(dst).st_mode) == 0o600
    assert '秘密值_DO_NOT_PRINT_987654' not in exe.stdout
    exe_report = json.loads(exe.stdout)
    assert exe_report['mode'] == 'execute'
    assert exe_report['file_writes'] == 1
    assert json.loads(dst.read_text(encoding='utf-8'))['strategyGovernance'] == APPROVED_BLOCK

    # Re-running against already-seeded dst as input MUST fail closed
    rerun = subprocess.run(
        [
            sys.executable,
            str(ROOT / 'tools' / 'seed_strategy_governance_kv.py'),
            '--input-file', str(dst),
            '--output-file', str(tmp_path / 'after2.json'),
            *APPROVED_CLI_ARGS,
            '--execute',
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert rerun.returncode != 0
    assert 'strategy_governance_already_exists' in rerun.stderr


def test_manifest_documents_five_strategy_governance_fields_and_activate_l4_policy_untouched():
    manifest = json.loads((ROOT / 'config' / 'kv' / 'manifest.json').read_text(encoding='utf-8'))
    trading_fields = manifest['keys']['trading:config']['fields']
    bounds = seed.load_field_bounds()

    for field, (lo, hi) in bounds.items():
        entry = trading_fields[f'strategyGovernance.{field}']
        assert entry['owner'] == 'trading:config'
        assert entry['type'] == 'integer'
        assert entry['range'] == f'[{lo}, {hi}]'
        assert entry['optional'] is False
        assert entry['no_default'] is True
        assert entry['optuna'] is False
        assert 'default' not in entry
        assert 'value' not in entry
        assert 'tools/seed_strategy_governance_kv.py' in entry['written_by']

    # Confirm standalone isolation: NOT wired into activate_l4_policy.py Paper grant chain
    activate_src = (ROOT / 'tools' / 'activate_l4_policy.py').read_text(encoding='utf-8')
    assert 'prepare-strategy-governance' not in activate_src
    assert 'seed_strategy_governance_kv' not in activate_src
