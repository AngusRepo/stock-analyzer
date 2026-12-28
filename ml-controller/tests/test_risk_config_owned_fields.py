"""board#736 write guard: no code path writes a trading:risk_config value missing a KV-owned field."""
import ast
import inspect
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import textwrap

import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / 'tools') not in sys.path:
    sys.path.insert(0, str(ROOT / 'tools'))

import activate_l4_policy  # noqa: E402
import risk_config_owned_fields as owned  # noqa: E402


def complete():
    value = {'system': {'killSwitch': False}, 'portfolio': {'drawdownHalt': 0.15}, 'position': {}}
    for path in owned.kv_owned_fields():
        parts = path.split('.')
        cur = value
        for seg in parts[:-1]:
            if not isinstance(cur.get(seg), dict):
                cur[seg] = {}
            cur = cur[seg]
        if not isinstance(cur.get(parts[-1]), dict):
            cur[parts[-1]] = 1
    return value


def test_field_list_is_parsed_from_the_typescript_source():
    """One source: the Python list is what riskConfig.ts exports (node evaluates the TS module)."""
    fields = owned.kv_owned_fields()
    assert len(fields) == len(set(fields)) and fields[0].startswith('position.') and fields[-1].startswith('portfolio.')
    assert 'portfolio.drawdownHalt' in fields
    assert len(fields) == 13
    tsx = ROOT / 'worker' / 'node_modules' / 'tsx'
    if shutil.which('node') is None or not tsx.exists():
        pytest.skip('node / worker node_modules not installed (the Worker suite runs the same contract)')
    script = ("import('./src/lib/riskConfig.ts').then(n => { const m = n.KV_OWNED_POSITION_FIELDS ? n : n.default; "
              "console.log(JSON.stringify([...m.KV_OWNED_POSITION_FIELDS.map(k => 'position.' + k), "
              "...m.KV_OWNED_PORTFOLIO_FIELDS.map(k => 'portfolio.' + k)])) })")
    result = subprocess.run(['node', '--import', 'tsx', '-e', script], cwd=ROOT / 'worker', capture_output=True,
                            text=True, timeout=120, check=True)
    assert list(fields) == json.loads(result.stdout.strip().splitlines()[-1])


def test_missing_fields_and_unreadable_source_fail_closed(tmp_path):
    assert owned.missing_kv_owned_fields(complete()) == []
    all_fields = owned.kv_owned_fields()
    for path in all_fields:
        expected = [p for p in all_fields if p == path or p.startswith(path + '.')]
        parts = path.split('.')
        for change in ('absent', 'null'):
            value = complete()
            parent = value
            for seg in parts[:-1]:
                parent = parent[seg]
            if change == 'absent':
                del parent[parts[-1]]
            else:
                parent[parts[-1]] = None
            assert owned.missing_kv_owned_fields(value) == expected
            with pytest.raises(RuntimeError, match=r'^risk_config_write_refused_missing_kv_owned:ctx:' + re.escape(json.dumps(expected)) + '$'):
                owned.require_complete_risk_config(value, 'ctx')
    assert owned.missing_kv_owned_fields(None) == list(all_fields)
    assert owned.missing_kv_owned_fields({**complete(), 'position': 'x'})[:2] == [
        p for p in all_fields if p.startswith('position.')]
    broken = tmp_path / 'riskConfig.ts'
    broken.write_text('export const KV_OWNED_POSITION_FIELDS = [] as const\n')
    with pytest.raises(RuntimeError, match='kv_owned_fields_unreadable:KV_OWNED_POSITION_FIELDS'):
        owned.kv_owned_fields(broken)


@pytest.mark.parametrize('direction', ['forward', 'rollback'])
@pytest.mark.parametrize('missing_path', [
    'portfolio.storedRiskV2',
    'portfolio.storedRiskV2.memberRules',
    'portfolio.regimeFamilyLevels',
    'portfolio.constructiveVolatile',
])
def test_activation_refuses_a_risk_config_write_missing_a_kv_owned_field(direction, missing_path):
    """Every l4_release_packet / l4_policy_activation packet reaches KV only through activate's pending writes:
    forward writes next_risk_config, a rollback (lower --to) writes rollback_risk_config. Both are checked."""
    good, bad = complete(), complete()
    parts = missing_path.split('.')
    parent = bad
    for seg in parts[:-1]:
        parent = parent[seg]
    del parent[parts[-1]]
    expected = [p for p in owned.kv_owned_fields() if p == missing_path or p.startswith(missing_path + '.')]
    start, target, label = (0, 1, 'source->P1') if direction == 'forward' else (1, 0, 'P1->source')
    pending = [('trading:risk_config', good, bad), ('trading:config', {}, {})]
    with pytest.raises(RuntimeError, match=r'risk_config_write_refused_missing_kv_owned:' + re.escape(label) + r':' + re.escape(json.dumps(expected))):
        activate_l4_policy.refuse_incomplete_risk_writes(pending, activate_l4_policy.chain_label(start, target))
    activate_l4_policy.refuse_incomplete_risk_writes([('trading:risk_config', bad, good), ('trading:config', {}, {'x': 1})], 'ok')


def test_activation_checks_before_any_write():
    """The check runs at the top level of main, right after step_writes and before the first KV write."""
    source = textwrap.dedent(inspect.getsource(activate_l4_policy.main))
    tree = ast.parse(source)
    calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
             and node.func.id == 'refuse_incomplete_risk_writes']
    assert len(calls) == 1
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    node = calls[0]
    while node in parents:
        node = parents[node]
        assert not isinstance(node, (ast.Try, ast.ExceptHandler, ast.For, ast.While, ast.Lambda)), type(node).__name__
    check = source.index('refuse_incomplete_risk_writes(pending')
    assert source.index('step_writes(chain, current, target)') < check < source.index('def put(name, value') \
        < source.index('put(key, to)')


def test_manual_write_check_cli(tmp_path):
    bad = complete()
    del bad['position']['maxSingleNamePct']
    bad['portfolio']['drawdownHalt'] = 0.987654
    path = tmp_path / 'value.json'
    for value, code in ((complete(), 0), (bad, 1)):
        path.write_text(json.dumps(value))
        result = subprocess.run([sys.executable, str(ROOT / 'tools' / 'risk_config_owned_fields.py'), 'check', str(path)],
                                capture_output=True, text=True, timeout=60)
        assert result.returncode == code, result.stderr
        assert '0.987654' not in result.stdout
    assert json.loads(result.stdout) == {'complete': False, 'missing_kv_owned_fields': ['position.maxSingleNamePct']}
