"""Exact saved pre-patch source/allocations, not invented market ROI."""
import base64
import ast
from copy import deepcopy
from datetime import datetime
import gzip
import hashlib
import json
from pathlib import Path

import pytest

from services import paired_nav_collection as source
from services.paired_nav_intervention import run_isolated_allocation
from services.paired_nav_atomic_allocation import allocation_economic_evidence
from services.paired_nav_journal import digest, freeze_snapshot, read_snapshot, stage_execution_receipt, mature_staged_pairs
from test_paired_nav_journal import DB, packet, receipt, FEES
from test_paired_nav_review_store import migrate

FIXTURE = Path(__file__).parent / 'fixtures/nav/opb-before-source-handoff.json.gz.b64'
FIXTURE_SHA = '02437b0c28dd8bd73a09c5204dad1044584bcc9a0fd0099f1657e60c4e0cfea0'


def original():
    raw = gzip.decompress(base64.b64decode(FIXTURE.read_text(encoding='ascii')))
    assert hashlib.sha256(raw).hexdigest() == FIXTURE_SHA
    return json.loads(raw)


def test_old_read_only_certificate_never_attests_new_l4_allocator():
    base = Path(source.__file__).parent
    cert = json.loads((base / 'allocator_source_equivalence.json').read_text())
    assert cert['evidence_fixture_sha256'] == FIXTURE_SHA
    actual = source.allocator_runtime_source_identity()
    # Preserve every old hash and add the new economic owners; never rewrite
    # the historical certificate to manufacture equivalence with this refactor.
    assert set(cert['runtime_source_identity']) <= set(actual)
    added = set(actual)-set(cert['runtime_source_identity'])
    assert {'l4_distribution.py','l4_portfolio.py','l4_distribution_runtime.py',
            'l4_distribution_context.py','l4_risk_history.py'} <= added
    assert actual != cert['runtime_source_identity']
    assert source.allocator_source_identity() == actual
    assert source.allocator_source_identity() != cert['policy_source_identity']
    for name, value in actual.items():
        assert hashlib.sha256((base/name).read_bytes()).hexdigest() == value
    archive = FIXTURE.parent / 'source-before-handoff'
    for name in ('paired_nav_collection.py','opb_nav_control.py','opb_nav_serving_source.json'):
        assert hashlib.sha256((archive/(name+'.txt')).read_bytes()).hexdigest() == cert['policy_source_identity'][name]
    # Historical control SQL remains available, with its original EV fence. The live fence only
    # wraps its two subqueries in json() (SQLite JSON subtype fix); the queried rows are unchanged.
    old_sql=json.loads((archive/'opb_nav_serving_source.json.txt').read_text())
    current=json.loads((base/'opb_nav_serving_source.json').read_text())['ev_fence_sql']
    unwrapped=(current.replace('  json((SELECT', '  (SELECT')
        .replace("ORDER BY p.model_name))),", "ORDER BY p.model_name)),")
        .replace("WHERE model_name='allocator_ev_fusion'))\n)", "WHERE model_name='allocator_ev_fusion')\n)"))
    assert current != old_sql['ev_fence_sql'] and old_sql['ev_fence_sql']==unwrapped


def test_new_capture_records_runtime_but_legacy_retry_does_not_rewrite_snapshot(monkeypatch):
    from test_paired_nav_intervention import inputs
    db = DB(legacy_assessments=False)
    fixed = datetime.fromisoformat('2026-09-07T14:00:00+00:00')
    def allocation(**kwargs):
        sink = kwargs.pop('allocation_evidence_sink')
        value = run_isolated_allocation(inputs=kwargs, inherited_state={})
        sink(value['capture'])
        return value['recommendations']
    def seal(*, legacy=False, **kwargs):
        if legacy:
            kwargs['content'].pop('allocator_runtime_source_identity', None)
        return freeze_snapshot(**kwargs, now=fixed)
    def capture(run_id):
        return source.run_and_capture_allocation(**inputs(), trading_config={'fees': FEES},
            risk_config={'maxSingleNamePct': .25}, signal_date='2026-09-07', source_run_id=run_id,
            query=db.query, writer=db.writer, run_allocation=allocation)[1]
    monkeypatch.setattr(source, 'freeze_snapshot', lambda **kw: seal(legacy=True, **kw))
    first = capture('legacy-schema-capture')
    assert first['status'] == 'allocation_context_frozen', first
    before = read_snapshot(db.query, first['snapshot_id'])
    monkeypatch.setattr(source, 'freeze_snapshot', seal)
    assert capture('legacy-schema-capture') == first
    assert read_snapshot(db.query, first['snapshot_id']) == before
    newer = capture('new-schema-capture')
    assert newer['status'] == 'allocation_context_frozen', newer
    content = read_snapshot(db.query, newer['snapshot_id'])['payload']['content']
    assert content['allocator_runtime_source_identity'] == source.allocator_runtime_source_identity()
    assert content['allocator_source_identity'] == source.allocator_source_identity()
    assert content['allocator_source_identity'] == content['allocator_runtime_source_identity']
    db.conn.close()


@pytest.fixture
def old_db():
    db = DB(legacy_assessments=False)
    migrate(db)
    f = original()
    for table, ddl in f['schemas'].items():
        if not db.query('SELECT name FROM sqlite_master WHERE type=? AND name=?', ['table', table]):
            db.conn.executescript(ddl)
        for row in f['tables'][table]:
            keys = list(row)
            db.conn.execute(f"INSERT INTO {table}({','.join(keys)}) VALUES({','.join('?' for _ in keys)})",
                            [row[k] for k in keys])
    db.conn.commit()
    yield db
    db.conn.close()


def parents(db):
    return [read_snapshot(db.query, row['snapshot_id']) for row in db.query(
        "SELECT snapshot_id FROM paired_nav_frozen_manifests_v1 WHERE snapshot_kind='allocation_context' ORDER BY signal_date", [])]


def test_saved_ten_day_outputs_are_auditable_but_new_policy_cannot_borrow_identity(old_db):
    db = old_db
    before = db.conn.total_changes
    originals = parents(db)
    assert len(originals) == 10
    assert source.allocator_runtime_source_identity() == source.allocator_source_identity()
    def compare_observed_capture(before, after):
        # In these ten fixed valid-EV examples only two advisory metadata fields
        # changed. This finite observation is NOT proof for missing-EV/SELL cases.
        expected = allocation_economic_evidence(before)
        actual = allocation_economic_evidence(after)
        assert actual['allocation_contract'].pop('ml_signal_role') == 'advisory_only'
        assert actual['allocation_contract'].pop('final_decision_owner') == 'allocator_opb_policy'
        assert actual == expected
    for parent in originals:
        c = parent['payload']['content']
        assert c['allocator_source_identity'] != source.allocator_source_identity()
        with pytest.raises(ValueError, match='paired_nav_allocator_source_changed'):
            source.replay_frozen_allocation(snapshot_id=parent['manifest']['snapshot_id'], query=db.query)
        baseline = run_isolated_allocation(inputs=c['inputs'], inherited_state=c['capture'].get('inherited_state') or {})
        assert baseline['output'] == c['formal_output']
        compare_observed_capture(c['capture'], baseline['capture'])
    plans = db.query("SELECT snapshot_id FROM paired_nav_frozen_manifests_v1 WHERE snapshot_kind='allocation_pair'", [])
    assert len(plans) == 10
    for row in plans:
        p = read_snapshot(db.query, row['snapshot_id'])['payload']['content']
        c = read_snapshot(db.query, p['allocation_context_snapshot_id'])['payload']['content']
        prior = json.loads(c['opb_candidate_selection']['registry_rows'][0]['offline_evidence_json'])
        candidate = run_isolated_allocation(inputs=c['inputs'], inherited_state=c['capture'].get('inherited_state') or {},
            owner='opb_arm_prior', candidate_checksum=p['candidate_checksum'], opb_prior=prior,
            decision_at=datetime.fromisoformat(c['opb_candidate_selection']['decision_cutoff_at']))
        assert candidate['output'] == p['candidate']['output']
        compare_observed_capture(p['candidate']['capture'], candidate['capture'])
    assert db.conn.total_changes == before


@pytest.mark.parametrize('name', [
    'recommendation_service.py', 'portfolio_allocation.py', 'online_portfolio_bandit.py',
    'alpha_framework.py', 'l4_alpha_ev_producer.py', 'allocator_ev_fusion.py', 'paired_nav_intervention.py',
    'expected_return_numeric.py', 'active_model_policy.py', 'paired_nav_collection.py', 'paired_nav_opb_prior.py',
    'opb_nav_control.py', 'opb_nav_serving_source.json'])
def test_unknown_change_in_any_source_cannot_reuse_old_identity(old_db, monkeypatch, name):
    actual = source.allocator_runtime_source_identity()
    actual[name] = '0' * 64
    monkeypatch.setattr(source, 'allocator_runtime_source_identity', lambda: actual)
    assert source.allocator_source_identity() == actual
    with pytest.raises(ValueError, match='paired_nav_allocator_source_changed'):
        source.replay_frozen_allocation(snapshot_id=parents(old_db)[-1]['manifest']['snapshot_id'], query=old_db.query)


def test_changed_selection_policy_preserves_old_ten_sessions_without_transferring_them(old_db, monkeypatch):
    from services import paired_nav_opb_candidate as opb, paired_nav_lifecycle as lifecycle
    from services.paired_nav_evidence import read_verified_nav_evidence
    from services.paired_nav_daily_review import run_daily_nav_reviews
    db = old_db
    originals = {t: db.query(f'SELECT * FROM {t} ORDER BY 1', []) for t in
        ('paired_nav_daily_journal_v1', 'paired_nav_review_records_v1', 'paired_nav_review_parts_v1')}
    assert len(originals['paired_nav_daily_journal_v1']) == 10
    old_pair = originals['paired_nav_daily_journal_v1'][0]['pair_id']
    clock = datetime.fromisoformat('2026-09-21T14:01:00+00:00')
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock.astimezone(tz) if tz else clock.replace(tzinfo=None)
    monkeypatch.setattr(lifecycle, 'datetime', Clock)
    monkeypatch.setattr(opb, 'freeze_snapshot', lambda **kw: freeze_snapshot(**kw, now=clock))
    context = deepcopy(parents(db)[-1]['payload']['content'])
    context.update(allocator_source_identity=source.allocator_source_identity(),
        allocator_runtime_source_identity=source.allocator_runtime_source_identity(),
        opb_candidate_selection=opb.select_opb_candidates(query=db.query, signal_date='2026-09-21', now=clock))
    parent = freeze_snapshot(signal_date='2026-09-21', source_run_id='approved-read-path-patch',
        snapshot_kind='allocation_context', content=context, query=db.query, writer=db.writer, now=clock)
    collected = opb.collect_opb_allocations(snapshot_id=parent['snapshot_id'], query=db.query, writer=db.writer)
    assert len(collected['plans']) == 1 and collected['plans'][0]['pair_id'] != old_pair, collected
    assert len(collected['lifecycle_transition_plan']) == 1
    assert collected['lifecycle_transition_plan'][0]['inherited_mature_sessions'] == 0
    assert not collected['lifecycle_transitions']
    item = collected['plans'][0]
    plan = read_snapshot(db.query, item['snapshot_id'])['payload']['content']
    # New comparator's first session, not a missing previous journal to invent.
    execution = packet('2026-09-22')
    execution.update({k: plan[k] for k in ('pair_id', 'owner', 'candidate_checksum', 'baseline_checksum')})
    execution.update(allocation_snapshot_id=item['snapshot_id'], configuration={**plan['configuration'], 'fees': FEES},
        schedule=[{'observed_at': '2026-09-22T00:00:00Z'}])
    execution['configuration_checksum'] = digest(execution['configuration'])
    sealed = freeze_snapshot(signal_date='2026-09-21', source_run_id=old_pair, snapshot_kind='execution_pair',
        content=execution, query=db.query, writer=db.writer, now=clock)
    clock = datetime.fromisoformat('2026-09-22T14:00:00+00:00')
    stage_execution_receipt(execution=receipt(execution, sealed, fills=[], marks={'2330': 155}),
        query=db.query, writer=db.writer, now=clock)
    mature_staged_pairs(business_date='2026-09-22', query=db.query, writer=db.writer, now=clock)
    evidence = read_verified_nav_evidence(business_date='2026-09-22', query=db.query, now=clock)
    matching = [p for p in evidence.pairs if p.pair_id == old_pair]
    assert len(matching) == 1 and len(matching[0].observations) == 10
    new_matching = [p for p in evidence.pairs if p.pair_id == item['pair_id']]
    assert len(new_matching) == 1 and len(new_matching[0].observations) == 1
    reviewed = run_daily_nav_reviews(business_date='2026-09-22', query=db.query, writer=db.writer, now=clock)
    assert not reviewed['failures'], reviewed
    for table, rows in originals.items():
        after = db.query(f'SELECT * FROM {table} ORDER BY 1', [])
        assert all(row in after for row in rows)
        assert len(after) == len(rows) + (1 if table == 'paired_nav_daily_journal_v1' else 0)


def test_empty_optional_session_status_fields_do_not_alter_historical_population_checksum(old_db):
    from services.paired_nav_daily_review import _introduced_families
    from services.paired_nav_evidence import read_verified_nav_evidence
    from services.paired_nav_review_store import read_review_record

    db = old_db
    stored = db.query("SELECT record_id, as_of_date, created_at FROM paired_nav_review_records_v1 WHERE record_kind='reservation'", [])
    assert len(stored) == 1
    reservation = read_review_record(query=db.query, record_id=stored[0]['record_id'])['body']
    evidence = read_verified_nav_evidence(
        business_date=stored[0]['as_of_date'],
        query=db.query,
        now=datetime.fromisoformat('2026-09-22T14:00:00+00:00'),
        _population_snapshot_ids=reservation.get('population_snapshot_ids'),
        _population_observed_at=datetime.fromisoformat(stored[0]['created_at']),
    )
    raw_pop = json.loads(evidence.population_json)
    for pair in raw_pop['pairs']:
        assert 'unobserved_session_dates' not in pair
        assert 'superseded_session_dates' not in pair
    introduced = json.loads(_introduced_families(evidence).population_json)
    assert introduced['population_checksum'] == reservation['population_checksum']
    # Historical certificate fixture hash remains completely untouched.
    base = Path(source.__file__).parent
    cert = json.loads((base / 'allocator_source_equivalence.json').read_text())
    assert cert['evidence_fixture_sha256'] == FIXTURE_SHA


def test_post_0930_explicit_empty_reservation_reverified_by_daily_review_and_candidate_decision(old_db, monkeypatch):
    """Post-5b24a387 (2026-09-30) reservations hashed explicit empty unobserved/superseded
    lists; HEAD must re-verify them in both run_daily_nav_reviews and read_nav_candidate_decision,
    keep canonical omitted-empty shape on new writes, and still fail closed on tampered digests."""
    from dataclasses import replace
    from services import paired_nav_population as pop
    from services.paired_nav_candidate_decision import read_nav_candidate_decision
    from services.paired_nav_daily_review import _introduced_families, run_daily_nav_reviews
    from services.paired_nav_evidence import read_verified_nav_evidence
    from services.paired_nav_journal import digest, encode
    from services.paired_nav_review_store import read_review_record

    db = old_db
    stored_orig = db.query(
        "SELECT record_id, as_of_date, created_at FROM paired_nav_review_records_v1 WHERE record_kind='reservation'", []
    )
    assert len(stored_orig) == 1
    day = stored_orig[0]['as_of_date']
    clock = datetime.fromisoformat('2026-09-22T14:00:00+00:00')

    # Verify _introduced_families(alt_raw) == population_with_explicit_empty_session_status(_introduced_families(raw))
    head_evidence = read_verified_nav_evidence(business_date=day, query=db.query, now=clock)
    raw_head = json.loads(head_evidence.population_json)
    raw_alt = pop.population_with_explicit_empty_session_status(raw_head)
    assert raw_alt is not None and raw_alt['population_checksum'] != raw_head['population_checksum']
    intro_from_alt_raw = json.loads(_introduced_families(replace(head_evidence, population_json=encode(raw_alt))).population_json)
    intro_from_helper = pop.population_with_explicit_empty_session_status(json.loads(_introduced_families(head_evidence).population_json))
    assert intro_from_helper == intro_from_alt_raw

    # Wipe pre-09/30 reservation & review rows and simulate a post-5b24a387 write (explicit empty lists).
    def _wipe_reviews():
        triggers = db.query("SELECT name, sql FROM sqlite_master WHERE type='trigger' AND tbl_name LIKE 'paired_nav_review%'", [])
        for t in triggers:
            db.conn.execute(f"DROP TRIGGER {t['name']}")
        ids = [r['record_id'] for r in db.query("SELECT record_id FROM paired_nav_review_records_v1 WHERE record_kind IN ('reservation','review')", [])]
        for rid in ids:
            db.conn.execute('DELETE FROM paired_nav_review_parts_v1 WHERE record_id=?', [rid])
            db.conn.execute('DELETE FROM paired_nav_review_records_v1 WHERE record_id=?', [rid])
        for t in triggers:
            db.conn.execute(t['sql'])
        db.conn.commit()
        return triggers

    _wipe_reviews()
    head_read_pop = pop.read_candidate_population

    def post_0930_read_pop(*args, **kwargs):
        canonical = head_read_pop(*args, **kwargs)
        alt = pop.population_with_explicit_empty_session_status(canonical)
        return alt if alt is not None else canonical

    monkeypatch.setattr(pop, 'read_candidate_population', post_0930_read_pop)
    first = run_daily_nav_reviews(business_date=day, query=db.query, writer=db.writer, now=clock)
    assert not first['failures'], first
    res_rows = db.query("SELECT record_id, payload_checksum FROM paired_nav_review_records_v1 WHERE record_kind='reservation'", [])
    assert len(res_rows) == 1
    res_rec = read_review_record(query=db.query, record_id=res_rows[0]['record_id'])
    assert res_rec['body']['population_checksum'] == intro_from_alt_raw['population_checksum']

    # Switch back to HEAD (canonical omitted-empty shape) and verify BOTH daily review AND candidate decision.
    monkeypatch.setattr(pop, 'read_candidate_population', head_read_pop)
    second = run_daily_nav_reviews(business_date=day, query=db.query, writer=db.writer, now=clock)
    assert not second['failures'], second
    assert second['status'] == 'daily_nav_reviews_current'
    assert second['runs'][0]['result']['reviews'][0]['status'] == 'existing_review_verified'

    pair = raw_head['pairs'][0]
    decision = read_nav_candidate_decision(
        owner=pair['owner'],
        candidate_checksum=pair['candidate_checksum'],
        candidate_artifact_id=pair['candidate_artifact_ids'][0],
        business_date=day,
        query=db.query,
        now=clock,
    )
    assert decision['review_id'] == 'sessions_10'
    assert decision['reservation_checksum'] == res_rows[0]['payload_checksum']

    # Fail-closed guard: a tampered reservation population_checksum matching NEITHER shape must still fail closed.
    triggers = db.query("SELECT name, sql FROM sqlite_master WHERE type='trigger' AND tbl_name LIKE 'paired_nav_review%'", [])
    for t in triggers:
        db.conn.execute(f"DROP TRIGGER {t['name']}")
    tampered_body = {**res_rec['body'], 'population_checksum': '0' * 64}
    tampered_raw = encode(tampered_body)
    tampered_checksum = digest(tampered_body)
    db.conn.execute('UPDATE paired_nav_review_parts_v1 SET payload_text=? WHERE record_id=? AND part_no=0', [tampered_raw, res_rows[0]['record_id']])
    db.conn.execute('UPDATE paired_nav_review_records_v1 SET payload_checksum=? WHERE record_id=?', [tampered_checksum, res_rows[0]['record_id']])
    for t in triggers:
        db.conn.execute(t['sql'])
    db.conn.commit()

    tampered_run = run_daily_nav_reviews(business_date=day, query=db.query, writer=db.writer, now=clock)
    assert tampered_run['failures'] and tampered_run['failures'][0]['reason'] == 'nav_review_immutable_input_conflict'
    with pytest.raises(ValueError, match='nav_decision_reservation_source_mismatch'):
        read_nav_candidate_decision(
            owner=pair['owner'],
            candidate_checksum=pair['candidate_checksum'],
            candidate_artifact_id=pair['candidate_artifact_ids'][0],
            business_date=day,
            query=db.query,
            now=clock,
        )
