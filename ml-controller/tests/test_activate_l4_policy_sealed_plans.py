"""activate_l4_policy reads the sealed L4 plans one plan per D1 request.

The full payload_json table outgrew a single D1 response (HTTP 500 on 2026-11-02, 49 plans, 128 MB).
"""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / 'tools') not in sys.path:
    sys.path.insert(0, str(ROOT / 'tools'))

import activate_l4_policy  # noqa: E402


class FakePaper:
    def __init__(self, plans):
        self.plans, self.calls = plans, []

    def query(self, sql, params=None):
        self.calls.append((sql, params))
        if sql.startswith('SELECT plan_id FROM'):
            return [{'plan_id': plan_id} for plan_id in sorted(self.plans)]
        assert 'plan_id=?' in sql, 'payloads must never be read for the whole table'
        (plan_id,) = params
        return [{'plan_id': plan_id, 'payload_json': self.plans[plan_id]}]


def test_sealed_plans_match_the_whole_table_read_one_plan_at_a_time():
    paper = FakePaper({'b': '{"n":2}', 'a': '{"n":1}', 'c': '{"n":3}'})
    assert activate_l4_policy.sealed_plans(paper) == [
        {'plan_id': 'a', 'payload_json': '{"n":1}'},
        {'plan_id': 'b', 'payload_json': '{"n":2}'},
        {'plan_id': 'c', 'payload_json': '{"n":3}'}]
    assert [params for _, params in paper.calls] == [None, ['a'], ['b'], ['c']]


def test_sealed_plans_of_an_empty_account_is_empty():
    assert activate_l4_policy.sealed_plans(FakePaper({})) == []


def _config(policy, variables):
    return {'trading_config': {'l4Distribution': {'policy': policy}}, 'risk_config': {'position': {'p': policy}},
            'allocator_source_identity': {'a.py': '1' * 64}, 'l3_inference_source_identity': {'b.py': '2' * 64},
            'native_execution_policy': {'execution_owner_version': 'native-paper-v1:' + '3' * 64,
                                        'variables': variables, 'frozen_kv': {}}}


def test_a_step_starts_when_only_trading_and_risk_config_differ():
    # Live is still at the previous step: the step's own writes are what differ.
    activate_l4_policy.pinned_before_write(_config('P1', {}), current=_config('S', {}))


def test_a_step_stops_before_any_write_while_a_retired_worker_variable_is_still_deployed():
    """PAPER-EXEC-FILL-GAP: the new chain's grants no longer pin FINLAB_L5_ODD_LOT_MAX_QUOTE_AGE_MS; activating
    before the Worker without it is deployed must fail before trading:config is written, not after."""
    import pytest
    live = _config('S', {'FINLAB_L5_ODD_LOT_MAX_QUOTE_AGE_MS': '10000'})
    with pytest.raises(RuntimeError, match='^runtime_configuration_not_pinned_before_write$'):
        activate_l4_policy.pinned_before_write(_config('P1', {}), current=live)


class FakeClock:
    def __init__(self):
        self.now, self.sleeps = 0.0, []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


def test_kv_readback_waits_out_a_stale_edge_cached_value():
    replies = iter([{'http_status': 200, 'body': ['old']}] * 3 + [{'http_status': 200, 'body': ['new']}])
    clock = FakeClock()
    assert activate_l4_policy.kv_readback_eventually(lambda name: next(replies), 'k', ['new'],
                                                     clock=clock, sleep=clock.sleep)
    assert clock.sleeps == [5, 5, 5]


def test_kv_readback_fails_once_the_window_passes():
    clock = FakeClock()
    assert not activate_l4_policy.kv_readback_eventually(lambda name: {'http_status': 200, 'body': ['old']}, 'k',
                                                         ['new'], clock=clock, sleep=clock.sleep)
    assert clock.now == 90
