"""Nightly cutover warm start (no switch packet): the cutover and every input come from live
state, a new context (L3 re-pin or allocator-source change) is warmed again, reruns are
idempotent, work is bounded per execution, guards fail closed and terminal, and the tool and
the nightly owner book a day through the same step. SQL runs on sqlite with the real DDL."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import sqlite3

import pytest

from services import l4_opb_arm_replay as replay
from services import l4_opb_cutover_warm_start as warm
from services import l4_opb_replay_dispatch as dispatch
from services.l4_opb_selection import (HORIZON_SESSIONS, LEDGER_SCHEMA_V2, REWARD_EXPOSURE_NORMALIZED,
                                       ROW_CUTOVER_WARM_START, ROW_LIVE, context_identity)
from test_l4_opb_v3_replay import LIVE

MIGRATIONS = Path(__file__).resolve().parents[2] / 'worker' / 'domain-migrations'
OLD = {'schema_version': 'paired-nav-formal-ml-baseline-v1', 'artifact_id': 'old', 'cohort_id': 'c0',
       'payload_checksum': '0' * 64, 'base_artifact_set_checksum': '1' * 64}
NEW = {'schema_version': 'paired-nav-formal-ml-baseline-v1', 'artifact_id': 'new', 'cohort_id': 'c1',
       'payload_checksum': '2' * 64, 'base_artifact_set_checksum': '3' * 64}
DAYS = ['2026-11-%02d' % d for d in (3, 4, 5, 6, 9, 10, 11, 12, 13, 16, 17, 18, 19, 20)]


class SqliteClient:
    """The D1 domain client surface (query, batch_execute) over sqlite with the real migration."""

    def __init__(self, migration, *, tables=None):
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = sqlite3.Row
        self.sql = []
        self.apply(migration, tables=tables)

    def apply(self, migration, *, tables=None):
        script = (MIGRATIONS / migration).read_text()
        if tables is not None:
            # Only the statements that create these tables and their indexes.
            script = ';'.join(s for s in script.split(';')
                              if any(f' {t}(' in s or f' {t} (' in s for t in tables) and 'CREATE' in s) + ';'
        self.db.executescript(script)
        return self

    def query(self, sql, params):
        self.sql.append(sql)
        return [dict(r) for r in self.db.execute(sql, list(params)).fetchall()]

    def batch_execute(self, statements):
        with self.db:
            for sql, params in statements:
                self.db.execute(sql, list(params))

    def plan(self, sql, params):
        return ' '.join(r['detail'] for r in self.query('EXPLAIN QUERY PLAN ' + sql, params))


def paper(plans):
    client = SqliteClient('paper/0005_l4_distribution.sql', tables=('l4_portfolio_plans_v1',))
    client.batch_execute([("INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,"
                           "allocation_snapshot_id,payload_json) VALUES(?,1,?,'p',1,'s',?)",
                           [f'plan-{day}-{i}', day, json.dumps({'l3_identity': l3, 'execution_scope': 'paper'})])
                          for i, (day, l3) in enumerate(plans)])
    return client


def live(max_observations=3, **opb):
    policy = deepcopy(LIVE)
    policy['artifact']['l3_identity'] = dict(NEW)
    policy['opb'].update(cutover_warm_start={'enabled': True, 'max_observations': max_observations}, **opb)
    return policy


class Booker:
    """book_warm_day stand-in: books every arm x session as warm rows through the real insert-or-verify."""

    def __init__(self, outcomes=None):
        self.calls, self.outcomes = [], outcomes or {}

    def __call__(self, *, live, day, cutover_signal_date, inputs, ensemble, clients, admission):
        self.calls.append((day, cutover_signal_date))
        outcome = self.outcomes.get(day)
        if isinstance(outcome, BaseException):
            raise outcome
        if outcome is not None:
            return outcome
        context = context_identity(live, live['artifact']['l3_identity'])
        records = []
        for arm_id, arm_digest in replay._arms(live):
            for offset in range(1, HORIZON_SESSIONS + 1):
                body = {'context_identity': context, 'signal_date': day, 'arm_digest': arm_digest,
                        'session_offset': offset, 'arm_id': arm_id, 'schema_version': LEDGER_SCHEMA_V2,
                        'reward_semantic': REWARD_EXPOSURE_NORMALIZED, 'row_kind': ROW_CUTOVER_WARM_START,
                        'status': 'complete', 'known_date': f'{day}T{offset}', 'arm_piece': .001, 'base_piece': 0.,
                        'market_piece': 0., 'arm_exposure': .2, 'base_exposure': .2, 'delta': .001,
                        'effective_digest': 'e' * 64, 'weights_json': '{}', 'current_json': '{}',
                        'score_source': 'fold_oof', 'snapshot_id': 's', 'plan_id': 'p', 'replay_plan_id': 'r',
                        'consistency': 'verified_inputs'}
                records.append({**body, 'payload_checksum': replay.digest(body), 'materialized_at': 'now'})
        before = len(clients['learning'].query('SELECT 1 FROM l4_opb_arm_replay_v2 WHERE context_identity=? '
                                               'AND signal_date=?', [context, day]))
        replay._insert_v2(clients['learning'], records)
        return {'status': 'already_materialized'} if before else {'status': 'materialized', 'rows': len(records)}


class Calendar:
    """canonical_market_daily calendar reads of the market proxy (hold_status).

    `known`: the DAYS calendar known through that day (the hold rules as replay_warm_day
    applies them). None: every hold has closed before any cutover (five sessions inside the
    signal day, sorting between it and the next date), for tests of the slot and queue rules,
    where the Booker stands in for the day's outcome."""

    def __init__(self, known=None):
        self.known, self.reads = known, []

    def query(self, sql, params):
        assert sql.startswith('SELECT date FROM canonical_market_daily') and params[0] == '0050', (sql, params)
        day, limit = params[1], params[2]
        self.reads.append(day)
        if self.known is None:
            return [{'date': f'{day}~{i}'} for i in range(1, limit + 1)]
        return [{'date': d} for d in DAYS if day < d <= self.known][:limit]


def run(policy, plans_client, learning, booker, *, through='2026-11-20', loads=None, known=None, **kw):
    loads = [] if loads is None else loads

    def load_inputs(live_, *, clients, raw_config, bucket):
        loads.append(live_)
        return {'inputs': {}, 'ensemble': {}, 'admission': {}, 'clients': {**clients, 'learning': learning}}
    return warm.auto_warm_start({'l4Distribution': policy}, through,
                                clients={'paper': plans_client, 'learning': learning, 'market': Calendar(known)},
                                load_inputs=load_inputs, book_day=booker, **kw)


def test_cutover_is_the_first_day_of_the_newest_live_l3_run():
    plans = [(d, OLD) for d in DAYS[:10]] + [(d, NEW) for d in DAYS[10:]]
    client = paper(plans)
    cutover, old, provisional = warm.cutover_plan(client.query, NEW, through='2026-11-20', scan_days=40)
    assert cutover == DAYS[10] and old == DAYS[:10][::-1] and provisional is False
    # No plan with the new L3 yet (the night after the KV switch): the next plan's signal date,
    # provisional (the first plan may come later).
    assert warm.cutover_plan(client.query, NEW, through=DAYS[9], scan_days=40) == (DAYS[9], DAYS[:10][::-1], True)
    # The live L3 fills the scan: live evidence covers the window, nothing to warm.
    assert warm.cutover_plan(client.query, NEW, through='2026-11-20', scan_days=4) == (None, [], False)
    # A day carrying the live L3 (a rollback) belongs to the live replay, never to the warm start.
    mixed = paper(plans + [(DAYS[5], NEW)])
    assert DAYS[5] not in warm.cutover_plan(mixed.query, NEW, through='2026-11-20', scan_days=40)[1]
    # Index range read on (account_id, signal_date): no table scan.
    detail = client.plan("SELECT signal_date,json_extract(payload_json,'$.l3_identity') AS l3 FROM l4_portfolio_plans_v1 "
                         "WHERE account_id=1 AND activated=1 AND signal_date<=? ORDER BY signal_date DESC LIMIT ?",
                         ['2026-11-20', 10])
    assert 'idx_l4_portfolio_plans_date' in detail and 'SCAN l4_portfolio_plans_v1' not in detail, detail


def test_disabled_or_v2_policy_does_nothing():
    off = live()
    off['opb']['cutover_warm_start'] = {'enabled': False, 'max_observations': 3}
    assert warm.auto_warm_start({'l4Distribution': off}, '2026-11-20', clients={}) == \
        {'status': 'skipped', 'reason': 'warm_start_disabled', 'progress': 0}
    assert warm.auto_warm_start({'l4Distribution': {'opb': {}}}, '2026-11-20', clients={})['reason'] == 'policy_not_v3'


def test_nightly_books_the_newest_missing_days_once():
    policy = live(max_observations=3)
    plans = paper([(d, OLD) for d in DAYS[:10]] + [(d, NEW) for d in DAYS[10:]])
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')
    booker, loads = Booker(), []
    out = run(policy, plans, learning, booker, loads=loads)
    assert out['status'] == 'ok' and out['cutover_signal_date'] == DAYS[10]
    assert [d for d, _ in booker.calls] == [DAYS[9], DAYS[8], DAYS[7]]
    assert {c for _, c in booker.calls} == {DAYS[10]}
    assert out['booked_days'] == 3 and out['progress'] == 3 * len(replay._arms(policy)) * HORIZON_SESSIONS
    # Rerun: two indexed reads, no input load, no write.
    booker.calls.clear()
    again = run(policy, plans, learning, booker, loads=loads)
    assert again['status'] == 'ok' and again['booked_days'] == 3 and again['progress'] == 0
    assert booker.calls == [] and len(loads) == 1
    # A higher max_observations continues further back from where it stopped.
    more = run(live(max_observations=5), plans, learning, booker, loads=loads)
    assert [d for d, _ in booker.calls] == [DAYS[6], DAYS[5]] and more['booked_days'] == 5
    # Every read is a primary-key range (no scan).
    context = context_identity(policy, NEW)
    for sql, params in (("SELECT signal_date,row_kind,arm_digest,COUNT(*) AS n FROM l4_opb_arm_replay_v2 "
                         "WHERE context_identity=? AND signal_date>=? AND signal_date<=? "
                         "GROUP BY signal_date,row_kind,arm_digest", [context, DAYS[0], DAYS[9]]),
                        ("SELECT signal_date,reason,detail_json,attempts FROM l4_opb_arm_replay_retry_v1 "
                         "WHERE context_identity=?", ['warm:' + context])):
        detail = learning.plan(sql, params)
        assert 'USING' in detail and 'SCAN' not in detail, detail


def test_a_new_context_is_warmed_again_and_the_old_one_is_left_alone():
    policy = live(max_observations=2)
    plans = paper([(d, OLD) for d in DAYS[:10]] + [(d, NEW) for d in DAYS[10:]])
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')
    run(policy, plans, learning, Booker())
    # Allocator-source or policy change: same L3, another context (here: a constraint).
    moved = deepcopy(policy)
    moved['constraints']['risk_aversion'] = 3.
    assert context_identity(moved, NEW) != context_identity(policy, NEW)
    booker = Booker()
    out = run(moved, plans, learning, booker)
    assert [d for d, _ in booker.calls] == [DAYS[9], DAYS[8]] and out['context_identity'] == context_identity(moved, NEW)
    # L3 re-pin: a new L3 moves the cutover to its own first plan.
    newer = {**NEW, 'artifact_id': 'newer', 'payload_checksum': '4' * 64}
    repinned = deepcopy(policy)
    repinned['artifact']['l3_identity'] = newer
    plans = paper([(d, OLD) for d in DAYS[:10]] + [(d, NEW) for d in DAYS[10:12]] + [(d, newer) for d in DAYS[12:]])
    booker = Booker()
    out = run(repinned, plans, learning, booker)
    assert out['cutover_signal_date'] == DAYS[12] and [d for d, _ in booker.calls] == [DAYS[11], DAYS[10]]


def test_budget_and_deadline_defer_to_the_next_execution():
    policy = live(max_observations=4)
    plans = paper([(d, OLD) for d in DAYS[:10]] + [(d, NEW) for d in DAYS[10:]])
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')
    loads = []
    out = run(policy, plans, learning, Booker(), budget=1, loads=loads)
    assert out['booked_days'] == 1 and out['deferred_dates'] == sorted([DAYS[8], DAYS[7], DAYS[6]])
    # The deadline has passed: nothing is loaded or solved, the wanted days are deferred.
    loads.clear()
    late = run(policy, plans, learning, Booker(), deadline_seconds=0, loads=loads)
    assert loads == [] and late['deferred_dates'] == sorted([DAYS[8], DAYS[7], DAYS[6]]) and late['progress'] == 0


def test_guards_fail_closed_and_terminal_failures_retry_then_stop():
    policy = live(max_observations=2)
    plans = paper([(d, OLD) for d in DAYS[:10]] + [(d, NEW) for d in DAYS[10:]])
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')
    booker = Booker({DAYS[9]: ValueError('l4_opb_warm_start_fold_not_out_of_sample:w3'),
                     DAYS[8]: {'status': 'skipped', 'reason': 'hold_not_closed_before_cutover'},
                     DAYS[7]: ConnectionResetError('gcs read reset')})
    out = run(policy, plans, learning, booker)
    # A guard (rejected) and a skip are terminal and hand their slot to an older day; a plain
    # failure keeps its slot and is retried on the next run.
    assert out['rejected_dates'] == [DAYS[9]] and out['failed_dates'] == [DAYS[7]]
    assert [d for d, _ in booker.calls] == [DAYS[9], DAYS[8], DAYS[7], DAYS[6]] and out['booked_days'] == 1
    queue = {r['signal_date']: r for r in learning.query('SELECT * FROM l4_opb_arm_replay_retry_v1', [])}
    assert queue[DAYS[9]]['attempts'] == warm.WARM_MAX_ATTEMPTS and queue[DAYS[8]]['attempts'] == warm.WARM_MAX_ATTEMPTS
    assert queue[DAYS[7]]['attempts'] == 1
    assert all(r['context_identity'] == 'warm:' + context_identity(policy, NEW) for r in queue.values())
    booker.calls.clear()
    again = run(policy, plans, learning, booker)
    # A rejection is reported in the run that makes it; afterwards it is counted only.
    assert [d for d, _ in booker.calls] == [DAYS[7]] and again['rejected_dates'] == [] and again['booked_days'] == 1
    assert again['rejected_total'] == 1
    # The last attempt makes it terminal: its slot goes to the next older day in the same run.
    booker.calls.clear()
    again = run(policy, plans, learning, booker)
    assert [d for d, _ in booker.calls] == [DAYS[7], DAYS[5]] and again['booked_days'] == 2
    assert learning.query('SELECT attempts FROM l4_opb_arm_replay_retry_v1 WHERE signal_date=?',
                          [DAYS[7]])[0]['attempts'] == warm.WARM_MAX_ATTEMPTS
    booker.calls.clear()
    assert run(policy, plans, learning, booker)['booked_days'] == 2 and booker.calls == []
    # A day that books after a retry leaves the queue.
    booker.outcomes.pop(DAYS[7])
    learning.batch_execute([('DELETE FROM l4_opb_arm_replay_retry_v1 WHERE signal_date=?', [DAYS[7]])])
    learning.batch_execute([warm._queue_statement('warm:' + context_identity(policy, NEW), DAYS[7], reason='failed',
                                                  outcome='failed', detail={}, terminal=False, at='t')])
    run(live(max_observations=3), plans, learning, booker)
    assert not learning.query('SELECT 1 FROM l4_opb_arm_replay_retry_v1 WHERE signal_date=?', [DAYS[7]])


def test_live_rows_are_never_warmed_over():
    policy = live(max_observations=2)
    plans = paper([(d, OLD) for d in DAYS[:10]] + [(d, NEW) for d in DAYS[10:]])
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')
    booker = Booker()
    run(policy, plans, learning, booker)
    # A day the live replay booked under this context (row kind live_context) is not ours.
    learning.db.execute('DROP TRIGGER l4_opb_arm_replay_v2_no_update')
    learning.db.execute('UPDATE l4_opb_arm_replay_v2 SET row_kind=? WHERE signal_date=?', [ROW_LIVE, DAYS[9]])
    booker.calls.clear()
    out = run(policy, plans, learning, booker)
    assert [d for d, _ in booker.calls] == [DAYS[7]] and out['booked_days'] == 2


def test_inputs_unavailable_fail_without_booking():
    policy = live(max_observations=2)
    plans = paper([(d, OLD) for d in DAYS[:10]] + [(d, NEW) for d in DAYS[10:]])
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')

    def broken(live_, **kw):
        raise ValueError('l4_opb_warm_start_bundle_checksum_mismatch')
    out = warm.auto_warm_start({'l4Distribution': policy}, '2026-11-20',
                               clients={'paper': plans, 'learning': learning, 'market': Calendar()},
                               load_inputs=broken, book_day=Booker())
    assert out['status'] == 'failed' and 'bundle_checksum_mismatch' in out['reason']
    assert out['failed_dates'] == sorted(DAYS[8:10]) and out['progress'] == 0


def _r33_ensemble():
    from test_r33_rank_pool import _ensemble
    return _ensemble()


def test_live_inputs_are_the_pinned_ensemble_and_its_byte_checked_bundle():
    ensemble = _r33_ensemble()
    identity = {'schema_version': 'paired-nav-formal-ml-baseline-v1',
                **{k: ensemble[k] for k in ('artifact_id', 'cohort_id', 'payload_checksum', 'base_artifact_set_checksum')}}
    row = {'payload_json': json.dumps(ensemble, sort_keys=True), 'payload_checksum': ensemble['payload_checksum']}
    query = lambda sql, params: [row] if params == [ensemble['artifact_id']] else []
    assert warm.live_ensemble(query, identity) == ensemble
    with pytest.raises(ValueError, match='ensemble_missing'):
        warm.live_ensemble(query, {**identity, 'artifact_id': 'other'})
    with pytest.raises(ValueError, match='ensemble_identity_mismatch'):
        warm.live_ensemble(lambda s, p: [row], {**identity, 'payload_checksum': 'f' * 64})

    bundle = {'cohort_id': ensemble['cohort_id'], 'manifest_checksum': ensemble['source_bundle']['manifest_checksum'],
              'calibration': {'payload_checksum': ensemble['source_bundle']['source_calibration_checksum']}}
    raw = json.dumps(bundle).encode()

    class Bucket:
        def __init__(self, data):
            self.data, self.paths = data, []

        def blob(self, path):
            self.paths.append(path)
            return type('Blob', (), {'download_as_bytes': lambda _self: self.data})()
    pinned = {**ensemble, 'source_bundle': {**ensemble['source_bundle'], 'sha256': hashlib.sha256(raw).hexdigest()}}
    bucket = Bucket(raw)
    assert warm.live_bundle(pinned, bucket=bucket) == bundle and bucket.paths == [ensemble['source_bundle']['path']]
    with pytest.raises(ValueError, match='bundle_checksum_mismatch'):
        warm.live_bundle(ensemble, bucket=Bucket(raw))
    other = json.dumps({**bundle, 'cohort_id': 'c9'}).encode()
    with pytest.raises(ValueError, match='bundle_identity_mismatch'):
        warm.live_bundle({**pinned, 'source_bundle': {**pinned['source_bundle'],
                                                      'sha256': hashlib.sha256(other).hexdigest()}}, bucket=Bucket(other))
    # The context is the merged config's; the alpha policy the raw KV's: they must agree.
    policy = live()
    with pytest.raises(ValueError, match='raw_config_mismatch'):
        warm._load_live_inputs(policy, clients={}, raw_config={'l4Distribution': {**policy, 'scope': 'x'}}, bucket=object())


def test_tool_and_nightly_book_a_day_through_the_same_step(monkeypatch, tmp_path):
    """Same day, same inputs: the tool (packet) and the nightly owner (live state) call book_warm_day alike."""
    import importlib.util
    import sys
    import types
    path = Path(__file__).resolve().parents[2] / 'tools' / 'opb_cutover_warm_start.py'
    spec = importlib.util.spec_from_file_location('opb_cutover_warm_start_tool_parity', path)
    tool = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(tool)
    policy = live(max_observations=2)
    raw = {'l4Distribution': policy, 'fees': {'commission': .001425, 'tax': .003},
           'alphaFramework': {'riskOverlay': {}}}
    ensemble = {'ensemble': 'object'}
    packet = {'writes': {'kv-config': {'after': json.dumps(raw)}}, 'ensemble': ensemble}
    (tmp_path / 'packet.json').write_text(json.dumps(packet))
    (tmp_path / 'bundle.json').write_text(json.dumps({'bundle': 1}))
    plans_days = DAYS[:10]
    inputs = {'oof_days': plans_days, 'table': None, 'windows': {}, 'oof_rows': []}
    seen = {'tool': [], 'nightly': []}

    class Paper:
        def query(self, sql, params):
            assert 'DISTINCT signal_date' in sql
            return [{'signal_date': d} for d in sorted(plans_days, reverse=True) if d <= params[0]][:params[2]]

    def recorder(name):
        def book(**kw):
            seen[name].append({k: kw[k] for k in ('day', 'cutover_signal_date', 'ensemble', 'admission')})
            return {'status': 'materialized', 'rows': 10}
        return book
    monkeypatch.setattr(warm, 'book_warm_day', recorder('tool'))
    monkeypatch.setattr(warm, 'load_warm_inputs', lambda bundle, **kw: inputs)
    monkeypatch.setattr('services.d1_domain_client.client_proxy_for_domain', lambda name: Paper())
    storage = types.SimpleNamespace(Client=lambda: types.SimpleNamespace(bucket=lambda name: object()))
    import google.cloud
    monkeypatch.setitem(sys.modules, 'google.cloud.storage', storage)
    monkeypatch.setattr(google.cloud, 'storage', storage, raising=False)
    tool.main(['--switch-packet', str(tmp_path / 'packet.json'), '--bundle', str(tmp_path / 'bundle.json'),
               '--cutover-signal-date', DAYS[10]])
    plans = paper([(d, OLD) for d in DAYS[:10]] + [(d, NEW) for d in DAYS[10:]])
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')
    warm.auto_warm_start({'l4Distribution': policy}, '2026-11-20',
                         clients={'paper': plans, 'learning': learning, 'market': Calendar()}, book_day=recorder('nightly'),
                         load_inputs=lambda live_, **kw: {'inputs': inputs, 'ensemble': ensemble,
                                                          'admission': warm.admission_inputs(raw), 'clients': {}})
    assert seen['tool'] == seen['nightly'] and [s['day'] for s in seen['tool']] == [DAYS[9], DAYS[8]]


def test_queue_upsert_on_the_real_table():
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')
    key = 'warm:' + 'c' * 64
    learning.batch_execute([warm._queue_statement(key, DAYS[0], reason='failed', outcome='failed', detail={'x': 1},
                                                  terminal=False, at='t1')])
    learning.batch_execute([warm._queue_statement(key, DAYS[0], reason='missing_price', outcome='missing_price',
                                                  detail={}, terminal=False, at='t2')])
    learning.batch_execute([warm._queue_statement(key, DAYS[1], reason='failed', outcome='rejected',
                                                  detail={'reason': 'l4_opb_warm_start_x'}, terminal=True, at='t3')])
    rows = {r['signal_date']: r for r in learning.query('SELECT * FROM l4_opb_arm_replay_retry_v1', [])}
    assert rows[DAYS[0]]['attempts'] == 2 and rows[DAYS[0]]['reason'] == 'missing_price'
    assert rows[DAYS[1]]['attempts'] == warm.WARM_MAX_ATTEMPTS and '"outcome":"rejected"' in rows[DAYS[1]]['detail_json']
    # The live context's queue read (by its own 64-hex key) never sees the warm namespace.
    assert replay._read_retry_queue(learning, LIVE) == {}


class CalendarBooker(Booker):
    """Booker over the DAYS calendar known through `known`: a hold with fewer than five known
    sessions is immature, one closing after the cutover is not closed (replay_warm_day's rules)."""

    def __init__(self, known, outcomes=None):
        super().__init__(outcomes)
        self.known = known

    def __call__(self, **kw):
        i = DAYS.index(kw['day'])
        sessions = [d for d in DAYS[i + 1:i + 1 + HORIZON_SESSIONS] if d <= self.known]
        if len(sessions) < HORIZON_SESSIONS:
            self.calls.append((kw['day'], kw['cutover_signal_date']))
            return {'status': 'immature', 'sessions': len(sessions)}
        if sessions[-1] > kw['cutover_signal_date']:
            self.calls.append((kw['day'], kw['cutover_signal_date']))
            return {'status': 'skipped', 'reason': 'hold_not_closed_before_cutover'}
        return super().__call__(**kw)


def test_replay_warm_day_calls_a_hold_with_fewer_than_five_sessions_immature():
    market = type('M', (), {'query': lambda self, sql, params: [{'date': d} for d in DAYS[6:9]]})()
    out = warm.replay_warm_day(live=live(), day=DAYS[5], cutover_business_date='2026-11-30', oof_rows=[], windows={},
                               table={}, ensemble={}, clients={'market': market}, pool=([], {}))
    assert out == {'status': 'immature', 'sessions': 3}
    assert warm._classify(out, provisional=False) == ('pending', False)
    closed = {'status': 'skipped', 'reason': 'hold_not_closed_before_cutover'}
    assert warm._classify(closed, provisional=True) == ('pending', False)
    assert warm._classify(closed, provisional=False) == ('skipped', True)


def test_a_provisional_cutover_never_makes_a_day_terminal_and_a_moved_cutover_books_it():
    policy = live(max_observations=2)
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')
    # Night 1: the KV switched, no plan under the new L3 yet: the cutover is the next plan's
    # signal date (provisional). Newer holds are immature or run past it: pending, no attempt.
    booker = CalendarBooker(DAYS[11])
    night1 = run(policy, paper([(d, OLD) for d in DAYS[:10]]), learning, booker, through=DAYS[10], known=DAYS[11])
    assert [d for d, _ in booker.calls] == [DAYS[5], DAYS[4]]   # the rest decided by the calendar, before any load
    assert night1['cutover_signal_date'] == DAYS[10] and night1['cutover_provisional'] is True
    assert night1['pending_dates'] == sorted(DAYS[6:10]) and night1['booked_days'] == 2
    assert learning.query('SELECT * FROM l4_opb_arm_replay_retry_v1', []) == []
    # Night 2: the first new plan came two days later (DAYS[12]): DAYS[6]'s hold now closes
    # before the cutover and books; DAYS[8]'s runs past a confirmed cutover (terminal).
    booker = CalendarBooker(DAYS[13])
    night2 = run(policy, paper([(d, OLD) for d in DAYS[:12]] + [(DAYS[12], NEW)]), learning, booker, through=DAYS[12],
                 known=DAYS[13])
    assert night2['cutover_signal_date'] == DAYS[12] and night2['cutover_provisional'] is False
    assert [d for d, _ in booker.calls] == [DAYS[7], DAYS[6]]
    assert night2['booked_days'] == 2 and night2['pending_dates'] == sorted(DAYS[9:12])
    context = context_identity(policy, NEW)
    booked = {r['signal_date'] for r in learning.query('SELECT DISTINCT signal_date FROM l4_opb_arm_replay_v2 '
                                                       'WHERE context_identity=?', [context])}
    assert booked == {DAYS[4], DAYS[5], DAYS[6], DAYS[7]}
    queue = {r['signal_date']: r['attempts'] for r in learning.query('SELECT * FROM l4_opb_arm_replay_retry_v1', [])}
    assert queue == {DAYS[8]: warm.WARM_MAX_ATTEMPTS}


def test_the_deadline_is_checked_again_after_the_input_load():
    policy = live(max_observations=2)
    plans = paper([(d, OLD) for d in DAYS[:10]] + [(d, NEW) for d in DAYS[10:]])
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')
    now, loads, booker = [0.], [], Booker()

    def slow_load(live_, *, clients, raw_config, bucket):
        loads.append(live_)
        now[0] = 101.                   # the load itself ran past the deadline
        return {'inputs': {}, 'ensemble': {}, 'admission': {}, 'clients': {**clients, 'learning': learning}}
    out = warm.auto_warm_start({'l4Distribution': policy}, '2026-11-20',
                               clients={'paper': plans, 'learning': learning, 'market': Calendar()}, load_inputs=slow_load, book_day=booker, started=0., clock=lambda: now[0],
                               deadline_seconds=100, load_deadline_seconds=50)
    assert len(loads) == 1 and booker.calls == []
    assert out['status'] == 'ok' and out['deferred_dates'] == sorted(DAYS[8:10]) and out['progress'] == 0
    assert learning.query('SELECT * FROM l4_opb_arm_replay_retry_v1', []) == []


def test_completeness_follows_the_current_arm_set():
    policy = live(max_observations=2)
    plans = paper([(d, OLD) for d in DAYS[:10]] + [(d, NEW) for d in DAYS[10:]])
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')
    run(policy, plans, learning, Booker())
    # An arm removed (the context does not hash the arm list): the booked days stay complete,
    # nothing is sent to book_warm_day again (no snapshot read), on any night.
    fewer = deepcopy(policy)
    fewer['opb']['arms'] = fewer['opb']['arms'][:1]
    assert context_identity(fewer, NEW) == context_identity(policy, NEW)
    for _ in range(2):
        booker, loads = Booker(), []
        out = run(fewer, plans, learning, booker, loads=loads)
        assert booker.calls == [] and loads == [] and out['booked_days'] == 2
    # An arm added: each booked day is due once (for the new arm), then complete again.
    more = deepcopy(policy)
    more['opb']['arms'].append({'id': 'ridge', 'l2_penalty': .02})
    booker = Booker()
    out = run(more, plans, learning, booker)
    assert [d for d, _ in booker.calls] == [DAYS[9], DAYS[8]] and out['booked_days'] == 2
    booker.calls.clear()
    assert run(more, plans, learning, booker)['booked_days'] == 2 and booker.calls == []


def test_a_day_that_kills_the_process_is_terminal_after_three_executions():
    policy = live(max_observations=2)
    plans = paper([(d, OLD) for d in DAYS[:10]] + [(d, NEW) for d in DAYS[10:]])
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')
    key = 'warm:' + context_identity(policy, NEW)
    # DAYS[9] takes the process down every time (OOM on its snapshot, task timeout): the
    # attempt was recorded before the day ran, so it counts although nothing after it does.
    for attempt in range(1, warm.WARM_MAX_ATTEMPTS + 1):
        booker = Booker({DAYS[9]: SystemExit(137)})
        with pytest.raises(SystemExit):
            run(policy, plans, learning, booker)
        assert [d for d, _ in booker.calls] == [DAYS[9]]
        row = learning.query('SELECT attempts,detail_json FROM l4_opb_arm_replay_retry_v1 WHERE context_identity=? '
                             'AND signal_date=?', [key, DAYS[9]])[0]
        assert row['attempts'] == attempt and '"outcome":"started"' in row['detail_json']
    # Terminal now: never run again; its slot goes to the next older day.
    booker = Booker({DAYS[9]: SystemExit(137)})
    out = run(policy, plans, learning, booker)
    assert [d for d, _ in booker.calls] == [DAYS[8], DAYS[7]] and out['booked_days'] == 2
    assert [r['signal_date'] for r in learning.query('SELECT signal_date FROM l4_opb_arm_replay_retry_v1', [])] == [DAYS[9]]
    # A day that booked before the execution died (its queue row not deleted yet) counts as
    # booked, and the row goes, even when it reached the attempt bound.
    learning.batch_execute([warm._queue_statement(key, DAYS[8], reason='failed', outcome='started', detail={},
                                                  terminal=True, at='t')])
    booker = Booker()
    out = run(policy, plans, learning, booker)
    assert booker.calls == [] and out['booked_days'] == 2
    assert not learning.query('SELECT 1 FROM l4_opb_arm_replay_retry_v1 WHERE signal_date=?', [DAYS[8]])
    # A day that comes back pending after its attempt was recorded keeps its earlier count.
    booker = Booker({DAYS[6]: {'status': 'immature', 'sessions': 4}})
    learning.batch_execute([warm._queue_statement(key, DAYS[6], reason='failed', outcome='failed', detail={},
                                                  terminal=False, at='t')])
    run(live(max_observations=3), plans, learning, booker)
    assert learning.query('SELECT attempts FROM l4_opb_arm_replay_retry_v1 WHERE signal_date=?', [DAYS[6]]) == \
        [{'attempts': 1}]


def test_an_immature_newest_day_never_loads_the_bundle_inputs():
    policy = live(max_observations=2)
    plans = paper([(d, OLD) for d in DAYS[:10]] + [(d, NEW) for d in DAYS[10:]])
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')
    # Cutover DAYS[10] (confirmed), the calendar known through DAYS[13]: DAYS[9]'s hold has four
    # sessions (immature); DAYS[8..6] run past the cutover (terminal, decided by the calendar);
    # DAYS[5] and DAYS[4] book, with one input load.
    loads, booker = [], Booker()
    first = run(policy, plans, learning, booker, known=DAYS[13], loads=loads)
    assert len(loads) == 1 and [d for d, _ in booker.calls] == [DAYS[5], DAYS[4]] and first['booked_days'] == 2
    assert first['pending_dates'] == [DAYS[9]]
    # Afterwards: the wanted days are booked and the newest day is still immature. One calendar
    # read for it each night; no GCS OOF, prices, manifest or L2 pool load, no book_warm_day.
    for _ in range(3):
        loads, booker = [], Booker()
        out = run(policy, plans, learning, booker, known=DAYS[13], loads=loads)
        assert loads == [] and booker.calls == [] and out['booked_days'] == 2 and out['pending_dates'] == [DAYS[9]]


def test_book_warm_day_loads_the_frozen_runs_pool_inside_the_replay(monkeypatch):
    seen = {}
    monkeypatch.setattr('services.r33_rank_pool.load_serving_pool',
                        lambda query, *, signal_date, screener_run_id: (['A'], {'run': screener_run_id, 'day': signal_date}))
    monkeypatch.setattr(warm, 'replay_warm_day', lambda **kw: seen.setdefault('replay', kw) and {'status': 'materialized'})
    ops = type('O', (), {'query': lambda self, sql, params: []})()
    inputs = {'oof_days': [DAYS[6]], 'table': 't', 'windows': 'w', 'oof_rows': 'r'}
    kwargs = dict(live=live(), cutover_signal_date='2026-11-17', inputs=inputs, ensemble='e',
                  clients={'market': None, 'paper': None, 'ops': ops},
                  admission={'alpha_policy': 'a', 'round_trip_cost': .005})
    assert warm.book_warm_day(day=DAYS[5], **kwargs) == {'status': 'skipped', 'reason': 'outside_new_bundle_oof'}
    assert 'replay' not in seen
    assert warm.book_warm_day(day=DAYS[6], **kwargs) == {'status': 'materialized'}
    replayed = seen['replay']
    # No snapshot read here: the run id comes from the frozen runtime the replay reads once.
    assert replayed.get('pool') is None and replayed['load_pool']('run-7') == (['A'], {'run': 'run-7', 'day': DAYS[6]})
    assert replayed['cutover_business_date'] == '2026-11-18' and replayed['alpha_policy'] == 'a'
    assert (replayed['table'], replayed['windows'], replayed['oof_rows'], replayed['ensemble']) == ('t', 'w', 'r', 'e')
    with pytest.raises(ValueError, match='pool_source_invalid'):
        warm.frozen_override(day=DAYS[6], scores={}, ensemble={}, l3_identity={}, curve={}, ehat_receipt={},
                             market_query=lambda s, p: [])
    override = warm.frozen_override(day=DAYS[6], scores={}, ensemble={}, l3_identity={}, curve={}, ehat_receipt={},
                                    market_query=lambda s, p: [], load_pool=lambda run_id: 1 / 0)
    with pytest.raises(ValueError, match='l2_pool_mismatch'):
        override({'signal_date': DAYS[6], 'account': {'holdings': []}}, [])


def _receipts(learning, business_date='2026-11-20'):
    return learning.query('SELECT * FROM l4_opb_arm_replay_runs_v1 WHERE business_date=? ORDER BY finished_at',
                          [business_date])


def test_job_writes_the_live_receipt_first_and_the_warm_start_in_its_own_field(monkeypatch):
    from datetime import datetime, timezone
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql').apply(
        'learning/0077_l4_opb_arm_replay_runs_warm_start.sql')
    order = []
    monkeypatch.setattr(replay, 'attach_daily_replay', lambda config, business_date, *, clients=None:
                        order.append('live') or {'status': 'ok', 'failed_dates': [], 'deferred_dates': ['2026-11-19'],
                                                 'rejected_dates': [], 'progress': 4, 'dates': {'2026-11-19': {}}})

    def warm_start(config, through, *, clients, started):
        # The live receipt is already there, incomplete, while the warm start runs.
        rows = _receipts(learning)
        order.append(('warm', through, [(r['execution_id'], r['complete'], r['warm_start_json']) for r in rows]))
        return {'status': 'ok', 'progress': 20, 'deferred_dates': ['2026-11-05'], 'failed_dates': ['2026-11-04'],
                'rejected_dates': [], 'pending_dates': [], 'cutover_signal_date': '2026-11-17', 'days': {'x': 'y'}}
    monkeypatch.setattr(warm, 'auto_warm_start', warm_start)
    at = datetime(2026, 11, 20, 15, tzinfo=timezone.utc)
    out = dispatch.independent_replay('2026-11-20', execution_id='e1', config={'l4Distribution': live()},
                                      clients={'learning': learning}, now=at)
    assert order == ['live', ('warm', '2026-11-20', [('e1', 0, '{"status":"running"}')])]
    # The live fields stay the live replay's own; the warm start is reported beside them.
    assert out['progress'] == 4 and out['failed_dates'] == [] and out['deferred_dates'] == ['2026-11-19']
    assert out['warm_start']['failed_dates'] == ['2026-11-04']
    rows = _receipts(learning)
    assert [r['execution_id'] for r in rows] == ['e1', 'e1/warm_start']
    newest = rows[-1]
    assert (newest['status'], newest['progress'], newest['failed_dates_json'], newest['deferred_dates_json']) == \
        ('ok', 4, '[]', '["2026-11-19"]')
    body = json.loads(newest['warm_start_json'])
    assert body['failed_dates'] == ['2026-11-04'] and body['deferred_dates'] == ['2026-11-05'] and 'days' not in body
    assert newest['complete'] == 0              # deferred warm days with progress: another execution tonight
    # A warm start that raises before any day: the live outcome stands, the failure is its own.
    monkeypatch.setattr(warm, 'auto_warm_start', lambda *a, **k: (_ for _ in ()).throw(RuntimeError('d1 down')))
    out = dispatch.independent_replay('2026-11-20', execution_id='e2', config={'l4Distribution': live()},
                                      clients={'learning': learning}, now=at.replace(hour=16))
    assert out['status'] == 'ok' and out['progress'] == 4 and out['warm_start']['status'] == 'failed'
    newest = _receipts(learning)[-1]
    assert newest['execution_id'] == 'e2/warm_start' and json.loads(newest['warm_start_json'])['status'] == 'failed'
    assert newest['status'] == 'ok'
    # The job killed inside the warm start (task timeout): tonight's live receipt is kept,
    # incomplete, so the Worker starts another execution.
    monkeypatch.setattr(warm, 'auto_warm_start', lambda *a, **k: (_ for _ in ()).throw(SystemExit(137)))
    with pytest.raises(SystemExit):
        dispatch.independent_replay('2026-11-20', execution_id='e3', config={'l4Distribution': live()},
                                    clients={'learning': learning}, now=at.replace(hour=17))
    newest = _receipts(learning)[-1]
    assert (newest['execution_id'], newest['complete'], newest['progress']) == ('e3', 0, 4)
    # Warm start off: one receipt, as before, with an empty warm field.
    off = live()
    off['opb']['cutover_warm_start']['enabled'] = False
    dispatch.independent_replay('2026-11-21', execution_id='e4', config={'l4Distribution': off},
                                clients={'learning': learning}, now=at)
    assert [(r['execution_id'], r['warm_start_json']) for r in _receipts(learning, '2026-11-21')] == [('e4', '{}')]
    # Scheduling and warm-start orchestration stay out of the OPB context.
    from services.paired_nav_collection import allocator_source_identity
    assert not {'l4_opb_replay_dispatch.py', 'l4_opb_cutover_warm_start.py'} & set(allocator_source_identity())


def test_receipt_written_before_migration_0077_keeps_the_live_fields():
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')
    result = {'status': 'ok', 'progress': 3, 'failed_dates': ['2026-11-18']}
    record = dispatch.write_run_receipt(learning, business_date='2026-11-20', execution_id='e1', result=result,
                                        warm={'status': 'ok', 'deferred_dates': []})
    row = _receipts(learning)[0]
    assert 'warm_start_json' not in row and row['progress'] == 3 and row['failed_dates_json'] == '["2026-11-18"]'
    assert record['complete'] == 1
    assert dispatch.warm_complete(None) and not dispatch.warm_complete({'status': 'running'})
    assert dispatch.warm_complete({'deferred_dates': ['d'], 'progress': 0}, live_progress=0)
    assert not dispatch.warm_complete({'deferred_dates': ['d'], 'progress': 5})


def test_live_inputs_load_from_the_learning_row_and_the_pinned_bundle(monkeypatch):
    ensemble = _r33_ensemble()
    policy = live()
    policy['artifact']['l3_identity'] = {'schema_version': 'paired-nav-formal-ml-baseline-v1',
                                         **{k: ensemble[k] for k in ('artifact_id', 'cohort_id', 'payload_checksum',
                                                                     'base_artifact_set_checksum')}}
    row = {'payload_json': json.dumps(ensemble), 'payload_checksum': ensemble['payload_checksum']}
    learning = type('L', (), {'query': lambda self, sql, params: [row]})()
    ops = type('O', (), {'query': lambda self, sql, params: []})()
    seen_schemes = []
    monkeypatch.setattr(warm, 'live_bundle', lambda ens, *, bucket: {'bundle_of': ens['cohort_id']})
    monkeypatch.setattr(
        warm, 'load_warm_inputs',
        lambda bundle, *, bucket, ops_query, score_weighting_schemes=(): (
            seen_schemes.append(list(score_weighting_schemes)), {'from': bundle}
        )[1],
    )
    raw = {'l4Distribution': policy, 'fees': {'commission': .001425, 'tax': .003}, 'alphaFramework': {'x': 1}}
    out = warm._load_live_inputs(policy, clients={'learning': learning, 'ops': ops}, raw_config=raw, bucket=object())
    assert out['ensemble'] == ensemble and out['inputs'] == {'from': {'bundle_of': ensemble['cohort_id']}}
    assert out['admission'] == warm.admission_inputs(raw) and out['clients']['ops'] is ops
    assert seen_schemes == [[]]

    # When a policy declares a score_weighting arm, _load_live_inputs forwards it to load_warm_inputs.
    policy_sw = deepcopy(policy)
    policy_sw['opb']['arms'] = [*policy_sw['opb']['arms'], {'id': 'fam_eq', 'score_weighting': 'family_equal'}]
    raw_sw = {**raw, 'l4Distribution': policy_sw}
    warm._load_live_inputs(policy_sw, clients={'learning': learning, 'ops': ops}, raw_config=raw_sw, bucket=object())
    assert seen_schemes == [[], ['family_equal']]


def test_tool_and_nightly_write_the_same_rows_without_stubs(monkeypatch, tmp_path, capsys):
    """Both paths run the real book_warm_day -> replay_warm_day -> replay_day_v3 and write into
    sqlite (real DDL); the rows are compared column by column. Only the leaves are fixtures: the
    market, OPS, Paper and learning tables (sqlite, the real SQL runs), the frozen snapshot, the
    allocator solve, and the bundle's GCS OOF load (one function, shared by both paths). The
    nightly path reads its ensemble from the learning row and its bundle through live_bundle."""
    import importlib.util
    import sys
    import types
    import numpy as np
    from services.l4_opb_selection import decision_inputs_digest
    from services.paired_nav_collection import allocator_source_identity
    from services.r33_calibration_job import load_l2_pool
    from services.r33_ensemble import EVIDENCE_KEY, build_ensemble
    from test_l4_opb_cutover_warm_start import _table
    from test_r33_rank_pool import MODELS, SOURCE, _book, _calibration, _identity

    table = _table()
    calendar = sorted(table['calendar_index'], key=table['calendar_index'].get)
    d1, d2, cutover = calendar[29], calendar[30], calendar[36]
    symbols, raws = _book()
    bundle = {'cohort_id': 'c1', 'manifest_checksum': 'f' * 64, 'calibration': {'payload_checksum': SOURCE}}
    bundle_raw = json.dumps(bundle).encode()
    ensemble = build_ensemble(
        cohort_id='c1', base_artifacts={m: {'artifact_id': f'{m}:c1', 'version': f'{m}-v1', 'checksum': 'a' * 64}
                                        for m in MODELS},
        source_bundle={'path': 'r33/monthly_candidates/c1/bundle.json', 'sha256': hashlib.sha256(bundle_raw).hexdigest(),
                       'manifest_checksum': 'f' * 64, 'oof_checks_checksum': 'c' * 64,
                       'source_calibration_checksum': SOURCE},
        serving_calibration=_calibration(),
        validation={'decision': 'PASS', 'oof_checks_status': 'pass', 'pit_certified': True,
                    'pit_certification_sha256': '9' * 64})
    identity = _identity(ensemble)
    policy = live(max_observations=2)
    policy['artifact']['l3_identity'] = identity
    raw = {'l4Distribution': policy, 'fees': {'commission': .001425, 'tax': .003}, 'alphaFramework': {'riskOverlay': {}}}

    # Market: FinLab prices and volumes for the pool and the proxy over the whole calendar.
    market = SqliteClient('market/0002_runtime_owned_tables.sql', tables=('canonical_market_daily',))
    rng = np.random.default_rng(11)
    market.batch_execute([("INSERT INTO canonical_market_daily(stock_id,date,source,lineage_json,as_of_date,volume,"
                           "adj_open,adj_close) VALUES(?,?,'finlab.price','{}',?,?,?,?)",
                           [s, d, d, float(rng.integers(200, 900)) * 1e3, 100. + i, (100. + i) * (1 + rng.normal(0, .01))])
                          for s in symbols + ['0050'] for i, d in enumerate(calendar)])
    # OPS: each day's L2 final selection (the frozen plan's run).
    ops = SqliteClient('ops/0001_ops_baseline.sql', tables=('screener_funnel_runs', 'screener_funnel_items'))
    ops.batch_execute([("INSERT INTO screener_funnel_runs(run_id,date,created_at) VALUES(?,?,?)",
                        [f'run-{d}', d, f'{d} 10:00:00']) for d in (d1, d2)]
                      + [("INSERT INTO screener_funnel_items(run_id,date,symbol,stage,decision,reason_code) "
                          "VALUES(?,?,?,'final_selection','pass','ok')", [f'run-{d}', d, s]) for d in (d1, d2) for s in symbols])
    # Paper: the frozen old-L3 plans and the first plan under the new L3 (the cutover).
    contents, plans_rows = {}, []
    for day in (d1, d2):
        _, receipt = load_l2_pool(ops.query, start=day, end=day)
        frozen = deepcopy(policy)
        frozen['artifact']['l3_identity'] = dict(OLD)
        frozen['runtime'] = {'signal_date': day, 'l3_identity': dict(OLD), 'predictions': {},
                             'r33_rank_pool': {'screener_run_id': f'run-{day}',
                                               'pool_membership_sha256': receipt['membership_sha256']},
                             'account': {'holdings': [{'symbol': symbols[0]}], 'nav': 1e6,
                                         'fees': {'buy_cost': .001, 'sell_cost': .004},
                                         'risk_limits': {'exposure_cap': .45, 'name_cap': .125, 'buys_halted': False}}}
        recommendations = [{'symbol': s, 'alpha_context': {'risk_overlay': {
            'volatility_level': 'normal', 'liquidity_level': 'normal', 'flags': [], 'penalty': 0., 'skip': False,
            'liquidity_detail': {'median_volume': 5e5}}}} for s in symbols]
        history = {'lookback': 252}
        contents[f'snap-{day}'] = {'allocator_source_identity': allocator_source_identity(),
                                   'inputs': {'alpha_policy': {'l4Distribution': frozen}, 'return_history': history,
                                              'recommendations': recommendations}}
        plan = {'execution_scope': 'paper', 'l3_identity': dict(OLD), 'weights': {symbols[0]: .2},
                'opb': {'arm_id': 'base', 'decision_inputs_digest': decision_inputs_digest(recommendations, frozen,
                                                                                           history, None)}}
        plans_rows.append((f'plan-{day}', day, f'snap-{day}', json.dumps(plan), f'{day}T13:00:00Z'))
    plans_rows.append(('plan-new', cutover, 'snap-new', json.dumps({'execution_scope': 'paper', 'l3_identity': identity}),
                       f'{cutover}T13:00:00Z'))
    plans = SqliteClient('paper/0005_l4_distribution.sql', tables=('l4_portfolio_plans_v1',))
    plans.batch_execute([("INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,"
                          "allocation_snapshot_id,payload_json,created_at) VALUES(?,1,?,'p',1,?,?,?)", list(r))
                         for r in plans_rows])
    monkeypatch.setattr('services.paired_nav_journal.read_snapshot', lambda query, snapshot_id: {
        'manifest': {'frozen_at': snapshot_id[5:] + 'T12:00:00Z'}, 'payload': {'content': deepcopy(contents[snapshot_id])}})
    # The bundle's fold-OOF (GCS) for both days, from the fold that tests them.
    inputs = {'table': table, 'oof_days': [d1, d2],
              'windows': {'w1': {'train_end': calendar[23], 'test_start': d1, 'test_end': d2}},
              'oof_rows': [{'prediction_date': day, 'symbol': s, 'model_name': m, 'raw_score': raws[s][m] + .01 * k,
                            'fold_id': 'w1'} for k, day in enumerate((d1, d2)) for s in symbols for m in MODELS]}

    seen_schemes = []

    def load_warm_inputs(bundle_, *, bucket, ops_query, score_weighting_schemes=()):
        assert bundle_ == bundle
        seen_schemes.append(list(score_weighting_schemes))
        return inputs
    monkeypatch.setattr(warm, 'load_warm_inputs', load_warm_inputs)
    solves = []

    def allocator(recommendations, policy_, *, return_history, forced_arm):
        runtime = policy_['runtime']
        solves.append((runtime['signal_date'], forced_arm, runtime['r33_rank_pool']['warm_start']['score_source'],
                       policy_['artifact']['training_label_known_max'] < runtime['signal_date'],
                       runtime['l3_identity'] == identity))
        # Targets follow the warm evidence (top expected excess among admitted names), and the
        # effective digest hashes every name's evidence: a row differs if any warm input does.
        evidence = {s: p[EVIDENCE_KEY] for s, p in runtime['predictions'].items()}
        admitted = [r['symbol'] for r in recommendations if not r['alpha_context']['risk_overlay']['skip']]
        top = sorted(admitted, key=lambda s: (-(evidence[s]['expected_excess'] or 0.), s))[:2]
        weights = {'base': {top[0]: .2}, 'risk_tilt': {top[0]: .05, top[1]: .05}}[forced_arm]
        return [{'_l4_portfolio_plan': {'plan_id': 'replay-' + forced_arm, 'weights': weights,
                                        'targets': {s: {'current_weight': 0.} for s in weights},
                                        'opb': {'arm_id': forced_arm, 'arm_inert': False,
                                                'effective_digest': replay.digest({'arm': forced_arm, 'e': evidence})}}}]
    monkeypatch.setattr('services.l4_distribution_runtime.run', allocator)

    def ledger(client):
        return [{k: v for k, v in r.items() if k != 'materialized_at'} for r in client.query(
            'SELECT * FROM l4_opb_arm_replay_v2 ORDER BY context_identity,signal_date,arm_digest,session_offset', [])]
    context = context_identity(policy, identity)

    # The tool, --write, from the switch packet.
    path = Path(__file__).resolve().parents[2] / 'tools' / 'opb_cutover_warm_start.py'
    spec = importlib.util.spec_from_file_location('opb_cutover_warm_start_tool_rows', path)
    tool = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(tool)
    (tmp_path / 'packet.json').write_text(json.dumps({'writes': {'kv-config': {'after': json.dumps(raw)}},
                                                      'ensemble': ensemble}))
    (tmp_path / 'bundle.json').write_text(json.dumps(bundle))
    by_tool = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')
    domains = {'paper': plans, 'learning': by_tool, 'market': market, 'ops': ops}
    monkeypatch.setattr('services.d1_domain_client.client_proxy_for_domain', lambda name: domains[name])
    storage = types.SimpleNamespace(Client=lambda: types.SimpleNamespace(bucket=lambda name: object()))
    import google.cloud
    monkeypatch.setitem(sys.modules, 'google.cloud.storage', storage)
    monkeypatch.setattr(google.cloud, 'storage', storage, raising=False)
    monkeypatch.setattr('subprocess.run', lambda cmd, **kw: types.SimpleNamespace(stdout='abc' if 'rev-parse' in cmd else ''))
    monkeypatch.setattr(tool, 'source_batch_guard', lambda ack_prs: {})
    argv = ['--switch-packet', str(tmp_path / 'packet.json'), '--bundle', str(tmp_path / 'bundle.json'),
            '--cutover-signal-date', cutover, '--write', '--deployed-sha', 'abc', '--expect-context', context]
    tool.main(argv)
    report = json.loads(capsys.readouterr().out)
    assert report['days_booked'] == 2 and report['context_identity'] == context, report

    # The nightly owner, from live state (learning row, byte-checked bundle, Paper plans).
    by_nightly = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql').apply(
        'learning/0072_active8_ensemble_same_cohort_recalibration.sql', tables=('active8_ensemble_artifacts_v1',))
    by_nightly.batch_execute([(
        "INSERT INTO active8_ensemble_artifacts_v1(artifact_id,cohort_id,training_run_id,knowledge_cutoff_date,"
        "schema_version,payload_json,payload_checksum,base_artifact_set_checksum,validation_decision,validation_json,"
        "archive_uri,state,production_effect) VALUES(?,?,'tr','2026-10-29','active8-oof-ensemble-serving-artifact-v1',"
        "?,?,?,'PASS','{}','gs://bucket/x','production',1)",
        [ensemble['artifact_id'], ensemble['cohort_id'], json.dumps(ensemble), ensemble['payload_checksum'],
         ensemble['base_artifact_set_checksum']])])

    class Bucket:
        def blob(self, name):
            assert name == ensemble['source_bundle']['path']
            return types.SimpleNamespace(download_as_bytes=lambda: bundle_raw)
    clients = {'paper': plans, 'learning': by_nightly, 'market': market, 'ops': ops}
    out = warm.auto_warm_start({'l4Distribution': policy}, cutover, clients=clients, raw_config=raw, bucket=Bucket())
    assert out['status'] == 'ok' and out['cutover_signal_date'] == cutover and out['booked_days'] == 2, out
    assert {d: r['status'] for d, r in out['days'].items()} == {d1: 'materialized', d2: 'materialized'}

    rows = ledger(by_tool)
    assert seen_schemes == [[], []]
    assert len(rows) == 2 * len(replay._arms(policy)) * HORIZON_SESSIONS and rows == ledger(by_nightly)
    assert {(r['context_identity'], r['row_kind'], r['score_source']) for r in rows} == \
        {(context, ROW_CUTOVER_WARM_START, 'fold_oof')}
    assert {r['signal_date'] for r in rows} == {d1, d2}
    # Every solve ran on the warm rank pool, the new L3 and the declared label horizon.
    assert len(solves) == 2 * 2 * len(replay._arms(policy))
    assert {s[2:] for s in solves} == {('fold_oof', True, True)}

    # Insert-or-verify across paths: the nightly over the tool's rows has nothing to do, and the
    # tool completes a day the nightly booked in part with the same rows.
    again = warm.auto_warm_start({'l4Distribution': policy}, cutover, clients={**clients, 'learning': by_tool},
                                 raw_config=raw, bucket=Bucket())
    assert again['booked_days'] == 2 and again['progress'] == 0 and again['days'] == {}
    partial = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')
    stored = by_nightly.query('SELECT * FROM l4_opb_arm_replay_v2 WHERE session_offset<=3', [])
    columns = list(stored[0])
    partial.batch_execute([(f"INSERT INTO l4_opb_arm_replay_v2({','.join(columns)}) "
                            f"VALUES({','.join('?' for _ in columns)})", [r[c] for c in columns]) for r in stored])
    domains['learning'] = partial
    tool.main(argv)
    assert json.loads(capsys.readouterr().out)['days_booked'] == 2
    assert ledger(partial) == ledger(by_nightly)
    # The comparison sees the warm inputs: other fold scores give other rows.
    inputs['oof_rows'] = [dict(r, raw_score=-r['raw_score']) for r in inputs['oof_rows']]
    other = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql').apply(
        'learning/0072_active8_ensemble_same_cohort_recalibration.sql', tables=('active8_ensemble_artifacts_v1',))
    other.batch_execute([("INSERT INTO active8_ensemble_artifacts_v1 SELECT * FROM (SELECT ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                          list(by_nightly.query('SELECT * FROM active8_ensemble_artifacts_v1', [])[0].values()))])
    warm.auto_warm_start({'l4Distribution': policy}, cutover, clients={**clients, 'learning': other}, raw_config=raw,
                         bucket=Bucket())
    changed = ledger(other)
    assert len(changed) == len(rows) and changed != rows


def test_t10_auto_warm_start_and_run_receipt_persist_membership_match_dates():
    """T10 (board#540 SA 12/13 Q-B, kills Mutation 8): membership_match_dates recorded in auto_warm_start & warm_start_json."""
    from datetime import datetime, timezone

    # 1) Early-exit receipt carries membership_match_dates == [].
    early = warm.auto_warm_start(
        {'l4Distribution': live()}, '2026-11-20',
        clients={'paper': paper([('2026-11-20', NEW)]),
                 'learning': SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql'),
                 'market': Calendar()},
    )
    assert early['status'] == 'skipped' and early['membership_match_dates'] == []

    # 2) Mixed materialized days: only pool_proof == 'membership_match' enters sorted membership_match_dates.
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql').apply(
        'learning/0077_l4_opb_arm_replay_runs_warm_start.sql')
    plans_client = paper([('2026-11-10', OLD), ('2026-11-12', OLD), ('2026-11-18', OLD), ('2026-11-20', NEW)])

    def fake_book(*, day, **kw):
        proof = 'membership_match' if day in ('2026-11-10', '2026-11-12') else 'recorded_run'
        return {'status': 'materialized', 'rows': 10, 'pool_proof': proof}

    out = run(live(), plans_client, learning, fake_book, through='2026-11-20')
    assert out['status'] == 'ok' and out['booked_days'] == 3
    assert out['membership_match_dates'] == ['2026-11-10', '2026-11-12']

    # 3) write_run_receipt persists membership_match_dates into l4_opb_arm_replay_runs_v1.warm_start_json.
    at = datetime(2026, 11, 20, 15, tzinfo=timezone.utc)
    dispatch.write_run_receipt(
        learning, business_date='2026-11-20', execution_id='e-t10/warm_start',
        result={'status': 'ok', 'progress': 4, 'failed_dates': [], 'deferred_dates': []},
        warm=out, now=at,
    )
    rows = _receipts(learning, '2026-11-20')
    body = json.loads(rows[-1]['warm_start_json'])
    assert body['membership_match_dates'] == ['2026-11-10', '2026-11-12']


# --- Board #743 C1 tests: input-fingerprint accounting, typed transient retries, truthful summary ---

def test_c1_fingerprint_prevents_same_input_recompute_and_recomputes_when_evidence_or_fold_changes():
    """C1: deterministic failure with same fingerprint is never recomputed; changing risk checksum or fold value recomputes."""
    policy = live(max_observations=2)
    plans = paper([(d, OLD) for d in DAYS[:10]] + [(d, NEW) for d in DAYS[10:]])
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')

    # Unseen deterministic ValueError (NO error-code whitelist) -> terminal immediately for this fingerprint!
    err = ValueError('l4_measured_risk_per_name_windows_insufficient')
    setattr(err, 'warm_risk_evidence_checksum', 'risk-cs-v1')
    setattr(err, 'warm_risk_source', warm.WARM_RISK_SOURCE)
    unseen = ValueError('brand_new_unlisted_deterministic_guard')
    setattr(unseen, 'warm_risk_evidence_checksum', 'risk-cs-unseen')
    setattr(unseen, 'warm_risk_source', warm.WARM_RISK_SOURCE)

    booker = Booker({DAYS[9]: err, DAYS[8]: unseen})
    checksums = {DAYS[9]: 'risk-cs-v1', DAYS[8]: 'risk-cs-unseen'}
    out1 = run(policy, plans, learning, booker, risk_checksum=lambda d: checksums.get(d, 'default'))
    assert out1['rejected_dates'] == [DAYS[8], DAYS[9]]
    assert out1['failed_dates'] == []
    assert out1['booked_days'] == 2
    assert [d for d, _ in booker.calls] == [DAYS[9], DAYS[8], DAYS[7], DAYS[6]]

    # Rerun with IDENTICAL risk checksum -> neither DAYS[9] nor DAYS[8] is recomputed!
    booker.calls.clear()
    out2 = run(live(max_observations=3), plans, learning, booker, risk_checksum=lambda d: checksums.get(d, 'default'))
    assert DAYS[9] not in [d for d, _ in booker.calls]
    assert DAYS[8] not in [d for d, _ in booker.calls]
    assert out2['rejected_total'] == 2

    # Now canonical evidence checksum changes for DAYS[9] -> fingerprint changes -> DAYS[9] recomputes and books!
    checksums[DAYS[9]] = 'risk-cs-v2-rebuilt'
    booker.outcomes.pop(DAYS[9])
    booker.calls.clear()
    out3 = run(live(max_observations=3), plans, learning, booker, risk_checksum=lambda d: checksums.get(d, 'default'))
    assert DAYS[9] in [d for d, _ in booker.calls]
    assert not learning.query('SELECT 1 FROM l4_opb_arm_replay_retry_v1 WHERE signal_date=?', [DAYS[9]])
    assert out3['booked_days'] == 3


def test_c1_legacy_terminal_retry_rows_without_fingerprint_recompute_automatically():
    """C1: pre-deploy prod retry rows (attempts=3, no input_fingerprint) recompute once C1/C3/C4 land."""
    policy = live(max_observations=2)
    plans = paper([(d, OLD) for d in DAYS[:10]] + [(d, NEW) for d in DAYS[10:]])
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')
    key = warm.WARM_QUEUE_PREFIX + context_identity(policy, NEW)
    # Seed legacy prod rows: 1 attempt risk error (DAYS[9]) + 3 attempts fold rejection (DAYS[8]), NO input_fingerprint.
    learning.batch_execute([
        ('INSERT INTO l4_opb_arm_replay_retry_v1(context_identity,signal_date,reason,detail_json,attempts,last_attempt_at) VALUES(?,?,?,?,?,?)',
         [key, DAYS[9], 'failed', json.dumps({'outcome': 'failed', 'reason': 'l4_measured_risk_per_name_windows_insufficient'}), 1, 't0']),
        ('INSERT INTO l4_opb_arm_replay_retry_v1(context_identity,signal_date,reason,detail_json,attempts,last_attempt_at) VALUES(?,?,?,?,?,?)',
         [key, DAYS[8], 'failed', json.dumps({'outcome': 'rejected', 'reason': 'l4_opb_warm_start_fold_labels_not_before_day:w5'}), 3, 't0']),
    ])
    booker = Booker()
    out = run(policy, plans, learning, booker)
    assert [d for d, _ in booker.calls] == [DAYS[9], DAYS[8]]
    assert out['booked_days'] == 2
    assert learning.query('SELECT * FROM l4_opb_arm_replay_retry_v1', []) == []


def test_c1_transient_exceptions_retry_by_type_and_summary_reports_warm_failures_truthfully():
    """C1: TimeoutError / ConnectionError / D1 transient retry; Finished summary never prints failed=0 when warm failed."""
    import oof_materialize_job_main as job

    policy = live(max_observations=1)
    plans = paper([(d, OLD) for d in DAYS[:10]] + [(d, NEW) for d in DAYS[10:]])
    learning = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')
    booker = Booker({DAYS[9]: TimeoutError('d1 timeout')})

    out1 = run(policy, plans, learning, booker)
    assert out1['failed_dates'] == [DAYS[9]] and out1['rejected_dates'] == []
    # Attempt 2 still retries TimeoutError.
    booker.outcomes[DAYS[9]] = ConnectionError('reset by peer')
    out2 = run(policy, plans, learning, booker)
    assert out2['failed_dates'] == [DAYS[9]]
    # Attempt 3 succeeds on transient recovery.
    booker.outcomes.pop(DAYS[9])
    out3 = run(policy, plans, learning, booker)
    assert out3['booked_days'] == 1 and out3['failed_dates'] == []

    # Truthful summary & Cloud Logging Finished line: warm failures/rejections MUST appear in failed=/rejected= + dates + attention.
    replay_result = {
        'status': 'ok',
        'progress': 0,
        'failed_dates': [],
        'deferred_dates': [],
        'rejected_dates': [],
        'warm_start': {
            'status': 'ok',
            'progress': 0,
            'failed_dates': ['2026-09-23', '2026-10-05'],
            'rejected_dates': ['2026-09-24'],
            'deferred_dates': ['2026-09-21'],
        },
    }
    summary = job._summary('opb-arm-replay:2026-12-15', replay_result, mode='opb_arm_replay')
    assert 'failed=2' in summary and 'failed=0' not in summary
    assert 'rejected=1' in summary
    assert 'warm_failed=2' in summary and 'warm_failed_dates=2026-09-23,2026-10-05' in summary
    assert 'warm_rejected=1' in summary and 'warm_rejected_dates=2026-09-24' in summary
    assert 'attention=opb_warm_rejected:1,opb_warm_failed:2,opb_warm_deferred:1' in summary


def test_r2_cutover_plan_with_digests_avoids_payload_json_scan_and_picks_earliest_plan():
    """#743 CR r1 必修 1 + #697 優點 #3: never select bare payload_json, use index SEARCH, pick earliest plan per day."""
    import re

    client = SqliteClient('paper/0005_l4_distribution.sql', tables=('l4_portfolio_plans_v1',))
    day = DAYS[9]
    cutover_day = DAYS[10]
    # Insert a LATER replan first, then an EARLIER formal plan on the same signal_date to prove ORDER BY created_at ASC, plan_id ASC.
    client.batch_execute([
        ("INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,"
         "allocation_snapshot_id,payload_json,created_at) VALUES(?,1,?,'p',1,?,?,?)",
         ['plan-late', day, 'snap-late',
          json.dumps({'l3_identity': OLD, 'opb': {'decision_inputs_digest': 'dig-late'}}),
          f'{day}T15:00:00Z']),
        ("INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,"
         "allocation_snapshot_id,payload_json,created_at) VALUES(?,1,?,'p',1,?,?,?)",
         ['plan-early', day, 'snap-early',
          json.dumps({'l3_identity': OLD, 'opb': {'decision_inputs_digest': 'dig-early'}}),
          f'{day}T13:00:00Z']),
        ("INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,"
         "allocation_snapshot_id,payload_json,created_at) VALUES(?,1,?,'p',1,?,?,?)",
         ['plan-new', cutover_day, 'snap-new',
          json.dumps({'l3_identity': NEW, 'opb': {'decision_inputs_digest': 'dig-new'}}),
          f'{cutover_day}T13:00:00Z']),
    ])

    cutover, old_days, provisional, plan_digests, plan_ids = warm._cutover_plan_with_digests(
        client.query, NEW, through=cutover_day, scan_days=20, cover_days=10,
    )
    assert cutover == cutover_day and old_days == [day] and provisional is False
    # Earliest activated plan (created_at ASC, plan_id ASC) wins, matching replay's first_formal_plan.
    assert plan_ids[day] == 'plan-early'
    from services.r33_isotonic_calibration import checksum
    assert plan_digests[day] == checksum({
        'plan_id': 'plan-early',
        'allocation_snapshot_id': 'snap-early',
        'decision_inputs_digest': 'dig-early',
    })

    # SQL-shape gate: SELECT projection MUST NOT select bare `payload_json` (only inside json_extract(...)).
    assert len(client.sql) == 1
    sql = client.sql[0]
    select_clause = sql.split('FROM')[0]
    stripped = re.sub(r'json_extract\([^)]*\)', '', select_clause)
    assert 'payload_json' not in stripped, f'bare payload_json must never be selected: {sql}'
    assert 'ORDER BY signal_date DESC, created_at ASC, plan_id ASC' in sql

    # EXPLAIN QUERY PLAN gate: index SEARCH, zero table SCAN.
    plan_text = client.plan(sql, [cutover_day, 60])
    assert 'idx_l4_portfolio_plans_date' in plan_text and 'SCAN' not in plan_text, plan_text


def test_r2_real_path_risk_checksum_recomputes_from_d1_without_hook_and_propagates_transient():
    """#743 CR r1 必修 2 + #697 優點 #1 + suggestion #3: real path (risk_checksum=None) recomputes live D1 risk checksum."""
    from datetime import date, datetime, timedelta, timezone
    import numpy as np
    from services.l4_opb_selection import MARKET_PROXY_DEFAULT

    target_day = '2026-10-07'
    cutover_day = '2026-10-20'
    symbols = ['2330', '2317', '2454']

    # Build 135 weekday sessions ending on cutover_day: 130 sessions up to target_day + 5 post-signal hold sessions.
    d = date.fromisoformat(target_day)
    hist_sessions = []
    while len(hist_sessions) < 130:
        if d.weekday() < 5:
            hist_sessions.append(d.isoformat())
        d -= timedelta(days=1)
    hist_sessions.reverse()
    d_fwd = date.fromisoformat(target_day) + timedelta(days=1)
    hold_sessions = []
    while len(hold_sessions) < 5:
        if d_fwd.weekday() < 5:
            hold_sessions.append(d_fwd.isoformat())
        d_fwd += timedelta(days=1)
    assert hold_sessions[-1] < cutover_day

    # Paper DB: target_day formal plan with `targets` keys + cutover_day plan under NEW L3.
    plans_db = SqliteClient('paper/0005_l4_distribution.sql', tables=('l4_portfolio_plans_v1',))
    plans_db.batch_execute([
        ("INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,"
         "allocation_snapshot_id,payload_json,created_at) VALUES(?,1,?,'p',1,?,?,?)",
         ['plan-target', target_day, 'snap-target',
          json.dumps({'l3_identity': OLD, 'targets': {s: {'target_weight': 0.1} for s in symbols},
                      'opb': {'decision_inputs_digest': 'dig-t'}}),
          f'{target_day}T13:00:00Z']),
        ("INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,"
         "allocation_snapshot_id,payload_json,created_at) VALUES(?,1,?,'p',1,?,?,?)",
         ['plan-cutover', cutover_day, 'snap-cutover',
          json.dumps({'l3_identity': NEW, 'targets': {}, 'opb': {'decision_inputs_digest': 'dig-c'}}),
          f'{cutover_day}T13:00:00Z']),
    ])
    # Verify _load_plan_target_symbols uses PK SEARCH and zero table SCAN.
    sym_sql = ("SELECT je.key AS symbol FROM l4_portfolio_plans_v1 p, json_each(p.payload_json, '$.targets') je "
               "WHERE p.plan_id=?")
    sym_plan = plans_db.plan(sym_sql, ['plan-target'])
    assert 'SEARCH p USING INDEX' in sym_plan and 'SCAN p' not in sym_plan, sym_plan
    assert warm._load_plan_target_symbols(plans_db.query, 'plan-target') == sorted(symbols)

    # Market DB: start with ONLY the last 15 history sessions + 5 hold sessions -> insufficient for 20 five-session windows!
    market_db = SqliteClient('market/0002_runtime_owned_tables.sql', tables=('canonical_market_daily',))
    rng = np.random.default_rng(7432)
    all_sessions = hist_sessions + hold_sessions
    prices_map = {
        s: 100.0 * np.cumprod(1.0 + rng.normal(0.0005, 0.015, size=len(all_sessions)))
        for s in symbols + [MARKET_PROXY_DEFAULT]
    }

    def seed_sessions(session_slice, target_symbols=None):
        syms = (symbols + [MARKET_PROXY_DEFAULT]) if target_symbols is None else target_symbols
        idxs = {day_str: idx for idx, day_str in enumerate(all_sessions)}
        market_db.batch_execute([
            ("INSERT OR IGNORE INTO canonical_market_daily(stock_id,date,source,adj_close,lineage_json,as_of_date) "
             "VALUES(?,?,'finlab.price',?,'{}',?)",
             [s, day_str, float(prices_map[s][idxs[day_str]]), day_str])
            for s in syms
            for day_str in session_slice
        ])

    # Market proxy has the full 130-session calendar, while stock symbols initially have only 15 sessions (< 20 windows).
    seed_sessions(all_sessions, target_symbols=[MARKET_PROXY_DEFAULT])
    seed_sessions(hist_sessions[-15:] + hold_sessions, target_symbols=symbols)

    policy = live(max_observations=1)
    policy['constraints']['return_history_lookback_sessions'] = 129
    policy['sealedExecution'] = {'require_matched_risk_horizon': True, 'minimum_covariance_windows': 20}
    learning_db = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql').apply(
        'learning/0077_l4_opb_arm_replay_runs_warm_start.sql')

    book_calls = []

    def real_risk_booker(*, live, day, cutover_signal_date, inputs, ensemble, clients, admission):
        book_calls.append(day)
        _, evidence = warm.rebuild_five_session_risk_evidence(
            clients['market'].query,
            symbols,
            day=day,
            lookback=129,
            minimum_windows=20,
            proxy=MARKET_PROXY_DEFAULT,
        )
        # Book rows like Booker so learning DB marks the day complete.
        Booker()(live=live, day=day, cutover_signal_date=cutover_signal_date, inputs=inputs,
                 ensemble=ensemble, clients=clients, admission=admission)
        return {'status': 'materialized', 'rows': 10, 'risk_source': warm.WARM_RISK_SOURCE,
                'risk_evidence_checksum': evidence['checksum']}

    def load_inputs(live_, *, clients, raw_config, bucket):
        return {'inputs': {}, 'ensemble': {}, 'admission': {}, 'clients': clients}

    # 1) First run (risk_checksum=None): D1 lacks history -> deterministic risk rejection recorded with packet checksum.
    out1 = warm.auto_warm_start(
        {'l4Distribution': policy}, cutover_day,
        clients={'paper': plans_db, 'learning': learning_db, 'market': market_db},
        load_inputs=load_inputs, book_day=real_risk_booker,
    )
    assert book_calls == [target_day]
    assert out1['rejected_dates'] == [target_day] and out1['booked_days'] == 0
    qrow = learning_db.query('SELECT attempts,detail_json FROM l4_opb_arm_replay_retry_v1 WHERE signal_date=?',
                             [target_day])[0]
    qdetail = json.loads(qrow['detail_json'])
    assert qrow['attempts'] == warm.WARM_MAX_ATTEMPTS
    assert qdetail['risk_source'] == warm.WARM_RISK_SOURCE
    assert len(qdetail['risk_evidence_checksum']) == 64

    # 2) Rerun with UNCHANGED D1 (risk_checksum=None): real path recomputes checksum from D1, matches stored fp -> SKIPPED!
    book_calls.clear()
    out2 = warm.auto_warm_start(
        {'l4Distribution': policy}, cutover_day,
        clients={'paper': plans_db, 'learning': learning_db, 'market': market_db},
        load_inputs=load_inputs, book_day=real_risk_booker,
    )
    assert book_calls == []
    assert out2['rejected_total'] == 1 and out2['failed_dates'] == []

    # 3) Transient D1 error during live risk checksum probe MUST NOT be swallowed (surfaces in failed_dates, not skipped).
    class FlakyMarket:
        def query(self, sql, params):
            if 'adj_close' in sql:
                raise TimeoutError('d1 transient timeout during risk probe')
            return market_db.query(sql, params)

    book_calls.clear()
    out_transient = warm.auto_warm_start(
        {'l4Distribution': policy}, cutover_day,
        clients={'paper': plans_db, 'learning': learning_db, 'market': FlakyMarket()},
        load_inputs=load_inputs, book_day=real_risk_booker,
    )
    assert book_calls == []
    assert out_transient['failed_dates'] == [target_day]
    assert out_transient['rejected_total'] == 0

    # 4) Backfill full 130 history sessions in D1 (risk_checksum=None): live checksum changes -> automatically RECOMPUTES & BOOKS!
    seed_sessions(hist_sessions)
    book_calls.clear()
    out3 = warm.auto_warm_start(
        {'l4Distribution': policy}, cutover_day,
        clients={'paper': plans_db, 'learning': learning_db, 'market': market_db},
        load_inputs=load_inputs, book_day=real_risk_booker,
    )
    assert book_calls == [target_day]
    assert out3['booked_days'] == 1 and out3['rejected_dates'] == [] and out3['failed_dates'] == []
    assert learning_db.query('SELECT * FROM l4_opb_arm_replay_retry_v1 WHERE signal_date=?', [target_day]) == []
    # Suggestion #3: per-day risk_evidence_checksums recorded in auto_warm_start receipt & persisted in warm_start_json!
    booked_cs = out3['risk_evidence_checksums'].get(target_day)
    assert booked_cs and len(booked_cs) == 64 and booked_cs != qdetail['risk_evidence_checksum']
    dispatch.write_run_receipt(
        learning_db, business_date=cutover_day, execution_id='e-r2/warm_start',
        result={'status': 'ok', 'progress': 0, 'failed_dates': [], 'deferred_dates': []},
        warm=out3, now=datetime(2026, 10, 20, 15, tzinfo=timezone.utc),
    )
    persisted = json.loads(_receipts(learning_db, cutover_day)[-1]['warm_start_json'])
    assert persisted['risk_evidence_checksums'] == {target_day: booked_cs}


def test_r3_post_override_replay_exception_attaches_risk_checksum_and_recomputes_on_d1_change(monkeypatch):
    """#743 CR r3 必修 2: exception raised in replay_day_v3 AFTER frozen_override still records risk checksum and recomputes on D1 change."""
    from datetime import date, timedelta
    import numpy as np
    from services.l4_opb_selection import MARKET_PROXY_DEFAULT
    from services.r33_ensemble import build_ensemble
    from test_l4_opb_cutover_warm_start import _pool as _warm_pool, _table as _warm_table
    from test_r33_rank_pool import MODELS, SOURCE, _calibration, _identity

    table = _warm_table()
    cal = sorted(table['calendar_index'], key=table['calendar_index'].get)
    target_day = cal[29]
    cutover_day = cal[36]
    symbols = [f'S{i:03d}' for i in range(20)]
    models = tuple(MODELS)
    ensemble = build_ensemble(
        cohort_id='c1',
        base_artifacts={m: {'artifact_id': f'{m}:c1', 'version': 'v1', 'checksum': 'a' * 64} for m in models},
        source_bundle={'path': 'p', 'sha256': 'b' * 64, 'manifest_checksum': 'c' * 64,
                       'oof_checks_checksum': 'd' * 64, 'source_calibration_checksum': SOURCE},
        serving_calibration=_calibration(),
        validation={'decision': 'PASS', 'oof_checks_status': 'pass', 'pit_certified': True,
                    'pit_certification_sha256': 'e' * 64},
    )
    identity = _identity(ensemble)

    # Build 130 weekday sessions ending on target_day + the 7 forward calendar sessions up to cutover_day.
    d = date.fromisoformat(target_day)
    hist_sessions = []
    while len(hist_sessions) < 130:
        if d.weekday() < 5:
            hist_sessions.append(d.isoformat())
        d -= timedelta(days=1)
    hist_sessions.reverse()
    hold_sessions = [c for c in cal[30:35]]
    all_sessions = sorted(set(hist_sessions) | set(hold_sessions))
    assert hold_sessions[-1] < cutover_day

    # Market DB: full 130+5 sessions so frozen_override's canonical risk rebuild SUCCEEDS.
    market_db = SqliteClient('market/0002_runtime_owned_tables.sql', tables=('canonical_market_daily',))
    rng = np.random.default_rng(7433)
    market_db.batch_execute([
        ("INSERT INTO canonical_market_daily(stock_id,date,source,adj_close,volume,lineage_json,as_of_date) "
         "VALUES(?,?,'finlab.price',?,?, '{}', ?)",
         [s, day_str, float(p), 500000.0, day_str])
        for s in symbols + [MARKET_PROXY_DEFAULT]
        for day_str, p in zip(all_sessions, 100.0 * np.cumprod(1.0 + rng.normal(0.0005, 0.015, size=len(all_sessions))))
    ])

    # Paper DB: formal plan with targets == symbols.
    plans_db = SqliteClient('paper/0005_l4_distribution.sql', tables=('l4_portfolio_plans_v1',))
    plans_db.batch_execute([
        ("INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,"
         "allocation_snapshot_id,payload_json,created_at) VALUES(?,1,?,'p',1,?,?,?)",
         ['plan-t', target_day, 'snap-t',
          json.dumps({'l3_identity': OLD, 'targets': {s: {'target_weight': 0.05} for s in symbols},
                      'opb': {'decision_inputs_digest': 'dig-t'}}),
          f'{target_day}T13:00:00Z']),
        ("INSERT INTO l4_portfolio_plans_v1(plan_id,account_id,signal_date,policy_identity,activated,"
         "allocation_snapshot_id,payload_json,created_at) VALUES(?,1,?,'p',1,?,?,?)",
         ['plan-c', cutover_day, 'snap-c',
          json.dumps({'l3_identity': identity, 'targets': {}, 'opb': {'decision_inputs_digest': 'dig-c'}}),
          f'{cutover_day}T13:00:00Z']),
    ])

    windows = {'w5': {
        'train_end': cal[28], 'test_start': target_day, 'test_end': target_day,
        'train_label_known_max': cal[28], 'purge_method': 'actual_label_known_date',
        'label_known_attested': True,
    }}
    oof_rows = [
        {'prediction_date': target_day, 'symbol': s, 'model_name': m, 'raw_score': float(k + 1), 'fold_id': 'w5'}
        for k, s in enumerate(symbols) for m in models
    ]

    policy = live(max_observations=1)
    policy['artifact']['l3_identity'] = identity
    policy['constraints']['return_history_lookback_sessions'] = 129
    policy['sealedExecution'] = {'require_matched_risk_horizon': True, 'minimum_covariance_windows': 20}
    learning_db = SqliteClient('learning/0075_l4_opb_arm_replay_v2.sql')

    replay_calls = []
    fail_after_override = [True]
    pool_members, pool_receipt = _warm_pool(symbols)
    pool_receipt = {**pool_receipt, 'signal_date': target_day}
    pool_sha = pool_receipt['membership_sha256']

    def fake_replay_day_v3(*, frozen_override, signal_date, **kw):
        replay_calls.append(signal_date)
        runtime = {
            'signal_date': signal_date,
            'l3_identity': dict(OLD),
            'r33_rank_pool': {'screener_run_id': 'run-1', 'pool_membership_sha256': pool_sha},
            'account': {'holdings': [{'symbol': symbols[0]}]},
            'predictions': {},
        }
        recs = [{'symbol': s} for s in symbols]
        # Runs real frozen_override (which runs real rebuild_five_session_risk_evidence and sets override.risk_evidence_checksum).
        frozen_override(runtime, recs)
        if fail_after_override[0]:
            raise ValueError('l4_five_session_held_observations_insufficient')
        Booker()(live=policy, day=signal_date, cutover_signal_date=cutover_day, inputs={}, ensemble={},
                 clients={'learning': learning_db}, admission={})
        return {'status': 'materialized', 'rows': 10}

    monkeypatch.setattr(replay, 'replay_day_v3', fake_replay_day_v3)

    def book_via_real_replay(*, live, day, cutover_signal_date, inputs, ensemble, clients, admission):
        return warm.replay_warm_day(
            live=live, day=day, cutover_business_date=warm.business_date_after(cutover_signal_date),
            oof_rows=inputs['oof_rows'], windows=inputs['windows'], table=inputs['table'],
            ensemble=ensemble, clients=clients,
            pool=(pool_members, pool_receipt),
        )

    def load_inputs(live_, *, clients, raw_config, bucket):
        return {
            'inputs': {'table': table, 'windows': windows, 'oof_rows': oof_rows, 'oof_days': [target_day]},
            'ensemble': ensemble,
            'admission': {},
            'clients': clients,
        }

    # 1) First run: frozen_override succeeds (computes 64-hex risk checksum), then replay_day_v3 raises downstream error.
    out1 = warm.auto_warm_start(
        {'l4Distribution': policy}, cutover_day,
        clients={'paper': plans_db, 'learning': learning_db, 'market': market_db},
        load_inputs=load_inputs, book_day=book_via_real_replay,
    )
    assert replay_calls == [target_day]
    assert out1['rejected_dates'] == [target_day] and out1['booked_days'] == 0
    qrow = learning_db.query('SELECT attempts,detail_json FROM l4_opb_arm_replay_retry_v1 WHERE signal_date=?',
                             [target_day])[0]
    qdetail = json.loads(qrow['detail_json'])
    assert qrow['attempts'] == warm.WARM_MAX_ATTEMPTS
    assert qdetail['risk_source'] == warm.WARM_RISK_SOURCE
    assert qdetail['risk_evidence_checksum'] != 'not_computed' and len(qdetail['risk_evidence_checksum']) == 64

    # 2) Rerun with UNCHANGED D1: probe recomputes identical 64-hex evidence checksum -> skipped (0 replay calls).
    replay_calls.clear()
    out2 = warm.auto_warm_start(
        {'l4Distribution': policy}, cutover_day,
        clients={'paper': plans_db, 'learning': learning_db, 'market': market_db},
        load_inputs=load_inputs, book_day=book_via_real_replay,
    )
    assert replay_calls == []
    assert out2['rejected_total'] == 1

    # 3) Modify ONE D1 canonical price -> live checksum changes -> fingerprint breaks -> recomputes and books!
    market_db.batch_execute([
        ("UPDATE canonical_market_daily SET adj_close = adj_close * 1.07 WHERE stock_id=? AND date=? AND source='finlab.price'",
         [symbols[0], hist_sessions[-10]]),
    ])
    fail_after_override[0] = False
    replay_calls.clear()
    out3 = warm.auto_warm_start(
        {'l4Distribution': policy}, cutover_day,
        clients={'paper': plans_db, 'learning': learning_db, 'market': market_db},
        load_inputs=load_inputs, book_day=book_via_real_replay,
    )
    assert replay_calls == [target_day]
    assert out3['booked_days'] == 1 and out3['rejected_dates'] == []
    assert learning_db.query('SELECT * FROM l4_opb_arm_replay_retry_v1 WHERE signal_date=?', [target_day]) == []
    assert out3['risk_evidence_checksums'][target_day] != qdetail['risk_evidence_checksum']

