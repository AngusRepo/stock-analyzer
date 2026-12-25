from datetime import datetime, timedelta, timezone

import pytest

from services.paper_corporate_source import materialize_corporate_source
from services.native_paper_source_capture import ImmutableNativeObjects
from test_native_paper_source_capture import Bucket


def test_immutable_source_is_saved_before_delivery_and_restart_cannot_fetch_new_terms():
    objects, calls = ImmutableNativeObjects(Bucket()), []
    now = datetime(2026, 9, 7, 23, tzinfo=timezone.utc)
    def reader(**kwargs):
        calls.append(kwargs)
        return {'schema_version': 'paper-corporate-source-v1', 'session_date': '2026-09-08',
            'source_checksum': 'a' * 64, 'tax_basis': 'gross_before_personal_tax', 'blockers': {},
            'covered_symbols': ['2330'], 'actions': [], 'observed_at': now.isoformat()}
    args = dict(session_date='2026-09-08', scope_id='paper-account-1', symbols=['2330'],
        outstanding_action_ids=[], objects=objects, reader=reader)
    first = materialize_corporate_source(**args, clock=lambda: now)
    assert first['account_mutations'] == 0 and len(calls) == 1
    assert materialize_corporate_source(**args, clock=lambda: now + timedelta(days=1)) == first
    assert len(calls) == 1
    with pytest.raises(ValueError, match='frozen_scope_changed'):
        materialize_corporate_source(**{**args, 'symbols': ['1101']}, clock=lambda: now)


@pytest.mark.parametrize('hour', [1, 6])
def test_new_historical_or_after_open_capture_cannot_become_accounting_source(hour):
    with pytest.raises(ValueError, match='live_preopen'):
        materialize_corporate_source(session_date='2026-09-08', scope_id='paper-account-1',
            symbols=[], outstanding_action_ids=[], objects=ImmutableNativeObjects(Bucket()),
            clock=lambda: datetime(2026, 9, 8, hour, tzinfo=timezone.utc))


def test_empty_account_never_claims_unqueried_universe_and_stale_source_is_rejected():
    now = datetime(2026, 9, 7, 23, tzinfo=timezone.utc)
    args = dict(session_date='2026-09-08', scope_id='paper-account-1',
        symbols=[], outstanding_action_ids=[], objects=ImmutableNativeObjects(Bucket()), clock=lambda: now)
    record = materialize_corporate_source(**args)
    assert record['snapshot']['covered_symbols'] == []
    with pytest.raises(ValueError, match='not_current_capture'):
        materialize_corporate_source(**{**args, 'symbols': ['2330'], 'objects': ImmutableNativeObjects(Bucket())},
            reader=lambda **kwargs: {'schema_version': 'paper-corporate-source-v1', 'session_date': '2026-09-08',
                'covered_symbols': ['2330'], 'actions': [], 'observed_at': '2026-09-06T23:00:00Z'})


def test_blocked_attempt_does_not_poison_the_first_writer_ready_delivery():
    from services.paired_nav_journal import digest
    objects = ImmutableNativeObjects(Bucket())
    now = datetime(2026, 9, 7, 23, tzinfo=timezone.utc)
    snapshot = {'schema_version': 'paper-corporate-source-v1', 'session_date': '2026-09-08',
        'source_checksum': 'a' * 64, 'tax_basis': 'gross_before_personal_tax', 'covered_symbols': ['2330'],
        'actions': [], 'observed_at': now.isoformat(), 'blockers': {'2330': ['issuer_latest_revision_not_linked']}}
    args = dict(session_date='2026-09-08', scope_id='paper-account-1', symbols=['2330'],
        outstanding_action_ids=[], objects=objects, reader=lambda **_: snapshot, clock=lambda: now)
    with pytest.raises(ValueError, match='blocked_before_publication'):
        materialize_corporate_source(**args)
    identity = {'owner': 'paper-corporate-source-v1', 'session_date': '2026-09-08', 'scope_id': 'paper-account-1'}
    assert objects.lookup_delivery(digest(identity)) is None
    snapshot = {**snapshot, 'blockers': {}}
    assert materialize_corporate_source(**args)['snapshot']['blockers'] == {}


@pytest.mark.parametrize('problem', ['duplicate_exchange', 'combined_stock', 'cash_leg_missing'])
def test_unbookable_combined_terms_never_poison_published_source(problem):
    objects = ImmutableNativeObjects(Bucket())
    now = datetime(2026, 9, 7, 23, tzinfo=timezone.utc)
    action = {'action_id': 'exchange', 'symbol': '2330', 'kind': 'exchange', 'ex_date': '2026-09-08',
              'payable_date': '2026-09-08', 'cash_per_share': 0., 'stock_per_share': .75}
    actions = [action]
    if problem == 'cash_leg_missing':
        action['capital_return_per_share'] = 2.5
    else:
        actions.append({**action, 'action_id': 'another', 'kind': 'stock' if problem == 'combined_stock' else 'exchange'})
    snapshot = {'schema_version': 'paper-corporate-source-v1', 'session_date': '2026-09-08',
        'source_checksum': 'a' * 64, 'tax_basis': 'gross_before_personal_tax', 'covered_symbols': ['2330'],
        'actions': actions, 'observed_at': now.isoformat(), 'blockers': {}}
    args = dict(session_date='2026-09-08', scope_id='paper-account-1', symbols=['2330'],
        outstanding_action_ids=[], objects=objects, reader=lambda **_: snapshot, clock=lambda: now)
    with pytest.raises(ValueError, match='combined_share_conversion|capital_cash_leg_missing'):
        materialize_corporate_source(**args)
    snapshot = {**snapshot, 'actions': [{**action, 'capital_return_per_share': 0.}]}
    assert materialize_corporate_source(**args)['snapshot'] == snapshot


def test_missed_session_catchup_and_suspensions_schema_validation():
    objects = ImmutableNativeObjects(Bucket())
    now = datetime(2026, 9, 9, 0, 20, tzinfo=timezone.utc)  # 08:20 TW pre-open on 2026-09-09
    missed_snap = {
        'schema_version': 'paper-corporate-source-v1', 'session_date': '2026-09-08',
        'source_checksum': 'b' * 64, 'tax_basis': 'gross_before_personal_tax',
        'covered_symbols': ['2431'], 'actions': [], 'blockers': {},
        'suspensions': [{
            'symbol': '2431', 'stop_date': '2026-09-01', 'resume_date': '2026-09-10',
            'kind': 'capital_reduction', 'official_source': 'official.corporate_suspension',
        }],
        'observed_at': now.isoformat(),
    }
    rec = materialize_corporate_source(
        session_date='2026-09-08', catchup_session_date='2026-09-09',
        scope_id='paper-account-1', symbols=['2431'], outstanding_action_ids=[],
        objects=objects, reader=lambda **_: missed_snap, clock=lambda: now,
    )
    assert rec['snapshot']['suspensions'][0]['official_source'] == 'official.corporate_suspension'
    # Invalid catchup_session_date (<= session_date) rejected
    with pytest.raises(ValueError, match='catchup_date_invalid'):
        materialize_corporate_source(
            session_date='2026-09-09', catchup_session_date='2026-09-09',
            scope_id='paper-account-1', symbols=['2431'], outstanding_action_ids=[],
            objects=objects, reader=lambda **_: missed_snap, clock=lambda: now,
        )
    # Invalid suspensions schema rejected
    bad_snap = {**missed_snap, 'suspensions': [{'symbol': '2431', 'stop_date': '2026-09-10', 'resume_date': '2026-09-08',
        'kind': 'capital_reduction', 'official_source': 'official.corporate_suspension'}]}
    with pytest.raises(ValueError, match='suspensions_invalid'):
        materialize_corporate_source(
            session_date='2026-09-08', catchup_session_date='2026-09-09',
            scope_id='paper-account-1', symbols=['2431'], outstanding_action_ids=[],
            objects=ImmutableNativeObjects(Bucket()), reader=lambda **_: bad_snap, clock=lambda: now,
        )
    # Catchup after market open (09:00+ TW) MUST be rejected with live_preopen_required!
    after_open = datetime(2026, 9, 9, 1, 5, tzinfo=timezone.utc)  # 09:05 TW
    with pytest.raises(ValueError, match='live_preopen_required'):
        materialize_corporate_source(
            session_date='2026-09-08', catchup_session_date='2026-09-09',
            scope_id='paper-account-1', symbols=['2431'], outstanding_action_ids=[],
            objects=ImmutableNativeObjects(Bucket()), reader=lambda **_: missed_snap, clock=lambda: after_open,
        )
    # Catchup with expanded symbol set MUST NOT overwrite an already-published historical delivery pointer!
    from services.paired_nav_journal import digest
    objs2 = ImmutableNativeObjects(Bucket())
    t0 = datetime(2026, 9, 8, 0, 20, tzinfo=timezone.utc)
    orig_snap = {
        'schema_version': 'paper-corporate-source-v1', 'session_date': '2026-09-08',
        'source_checksum': 'c' * 64, 'tax_basis': 'gross_before_personal_tax',
        'covered_symbols': ['2330'], 'actions': [], 'blockers': {}, 'observed_at': t0.isoformat(),
    }
    materialize_corporate_source(
        session_date='2026-09-08', scope_id='paper-account-1', symbols=['2330'],
        outstanding_action_ids=[], objects=objs2, reader=lambda **_: orig_snap, clock=lambda: t0,
    )
    delivery_id = digest({'owner': 'paper-corporate-source-v1', 'session_date': '2026-09-08', 'scope_id': 'paper-account-1'})
    orig_ptr = objs2.lookup_delivery(delivery_id)
    assert orig_ptr is not None
    expanded_snap = {**missed_snap, 'covered_symbols': ['2330', '2431']}
    rec2 = materialize_corporate_source(
        session_date='2026-09-08', catchup_session_date='2026-09-09',
        scope_id='paper-account-1', symbols=['2330', '2431'], outstanding_action_ids=[],
        objects=objs2, reader=lambda **_: expanded_snap, clock=lambda: now,
    )
    assert rec2['snapshot']['covered_symbols'] == ['2330', '2431']
    assert objs2.lookup_delivery(delivery_id) == orig_ptr, 'catchup must never overwrite sealed historical delivery pointer'
