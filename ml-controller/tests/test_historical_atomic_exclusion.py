from copy import deepcopy
import pytest
from services.historical_atomic_exclusion import valid, ERRORS
from services.paired_nav_pipeline import pipeline_shadow_errors
from services.paired_nav_journal import digest


def _archived_collection(*, signal_date='2026-10-15', trade_date='2026-10-16',
                         frozen_at='2026-10-16T13:33:25+08:00', prospective=0):
    original = {
        'status': 'failed', 'stage': 'atomic_candidate_setup', 'reason': 'paired_nav_atomic_no_executable_plans',
        'snapshot_id': 'a' * 64, 'prospective': False, 'nav_maturity_credit': 0, 'promotion_allowed': False,
        'atomic_collection': {'status': 'historical_not_prospective', 'plans': [], 'nav_maturity_credit': 0},
        'atomic_daily': {'status': 'incomplete', 'reason': 'requires_allocation_and_native_execution'},
    }
    manifest = {
        'snapshot_id': 'a' * 64, 'prospective': prospective, 'snapshot_kind': 'allocation_context',
        'signal_date': signal_date, 'source_run_id': 'root', 'payload_checksum': 'c' * 64,
        'frozen_at': frozen_at,
    }
    cold = {'snapshot_id': 'a' * 64, 'payload_checksum': 'c' * 64}
    body = dict(
        schema_version='historical-atomic-exclusion-v1', excluded_domain='atomic_native_comparison',
        signal_date=signal_date, trade_date=trade_date, canonical_run_id='root',
        manifest=deepcopy(manifest), cold_receipt=deepcopy(cold), original_collection=deepcopy(original),
        nav_maturity_credit=0, promotion_allowed=False, prospective_credit=False, can_write_order=False,
    )
    return {**original, 'status': 'historical_not_prospective',
            'historical_exclusion': {**body, 'receipt_checksum': digest(body)}}


def test_archived_oct15_historical_exclusion_remains_valid_in_pipeline_shadow_errors():
    collection = _archived_collection()
    assert valid(collection) is True
    assert pipeline_shadow_errors(collection) == []
    tampered = deepcopy(collection)
    tampered['historical_exclusion']['original_collection']['reason'] = 'unknown_error'
    assert valid(tampered) is False
    assert pipeline_shadow_errors(tampered) == ['paired_nav:invalid_historical_exclusion']


@pytest.mark.parametrize('errors,expected', [([], 'completed'), (['d1_write:failed'], 'error')])
def test_archived_historical_exclusion_never_silences_unrelated_serving_failures(errors, expected):
    from graphs.daily_pipeline_v2 import _pipeline_terminal_result
    from test_pipeline_terminal_truth import _closed_metrics
    state = {
        'run_date': '2026-10-15', 'producer_run_id': 'root',
        'paired_nav_collection': _archived_collection(),
        'metrics': _closed_metrics(), 'errors': errors,
    }
    result = _pipeline_terminal_result(state, run_date=state['run_date'], elapsed=0)
    assert result['status'] == expected and result['critical_errors'] == errors
    assert result['paired_nav_collection']['historical_exclusion']['nav_maturity_credit'] == 0


@pytest.mark.parametrize('signal_date,trade_date,frozen_at', [
    ('2026-10-14', '2026-10-16', '2026-10-16T13:33:25+08:00'),
    ('2026-10-16', '2026-10-16', '2026-10-16T13:33:25+08:00'),
    ('2026-10-15', '2026-10-19', '2026-10-19T13:33:25+08:00'),
    ('2026-10-16', '2026-10-19', '2026-10-19T13:33:25+08:00'),
    ('2026-10-15', '2026-10-16', '2026-10-16T08:59:59+08:00'),
])
def test_historical_exclusion_valid_rejects_other_days_collection(signal_date, trade_date, frozen_at):
    collection = _archived_collection(signal_date=signal_date, trade_date=trade_date, frozen_at=frozen_at)
    assert valid(collection) is False
    assert pipeline_shadow_errors(collection) == ['paired_nav:invalid_historical_exclusion']
