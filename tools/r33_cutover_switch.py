"""R33-NEW-15: switch Paper to the R33 roster strategy, one go-gated step at a time.

  prebuild-table  read-only (runs BEFORE controller deploy on a clean checkout of the new release):
            rebuilds the v4 adj_close serving table from the cohort's sealed GCS bundle + OPS pool +
            live trading:config, verifies B-1 sanity, byte-identical round-trip, and fail-closed
            extreme_vol_admission preflight, and writes only the local table JSON (0 cloud writes)
  prepare   read-only: KV, Worker-merged config, D1 pointers, GCS bundle; writes a local packet
  activate  dry-run unless --execute: run the next step (kv-config -> admission -> grant ->
            r33-row -> promotion); --step must name it, so a step never runs out of order
  rollback  dry-run unless --execute: undo the last done step (promotion is manual, see below);
            kv-config of a pre-R33 packet also needs --swing-hard-stop-pct/--swing-max-hold-sessions

Every write re-reads the live value first and must find exactly what the previous step left;
every write is read back. Each --execute needs Wei's go for that step. The promotion step is
the original atomic publisher (per roster model one champion pointer and one registry row,
plus 1 ensemble pointer: 4+4+1 for the four-model roster).
Never dispatches a job, never touches Live, never writes a plan.

Recalibration (L3-EV-STEP): the same cohort with a new serving estimator is the same five steps
under a new R33 object. prepare refuses it unless --recalibration-approval names the cohort, the
live serving table, the new estimator and the exact new table (r33_switch.recalibration); the new
table is rebuilt from the sealed inputs byte for byte like any cutover and is stored write-once
at its own estimator's path, so the live table is never overwritten.

Config changes (CFG-RETIRE-DEAD-RISKOVERLAY-KNOBS): prepare --config-changes FILE applies a reviewed
r33-cutover-config-changes-v1 change of r33_cutover.CONFIG_CHANGE_PATHS under the same grant. A
tools/r33_cutover_config_changes_*.json not wholly live yet (pending or partially applied) must be named or
declined (--no-config-changes); a malformed one refuses prepare. Before the kv-config write the live Worker
must serve the deployed controller source's Worker unit (deploy_units provenance); otherwise nothing is
written. The kv-config dry-run shows the same check (worker_check) and exits non-zero when it would block.

Non-regression guard (#641 / #841 / Wei 12/05 & 12/21 Q3): whenever a cutover changes cohorts, prepare reads
the fixed write-once receipt at r33/auto_promotion/<bundle cohort>/nonregression_series.json before
rebuilding the serving table, loads thresholds (hac_level, min_upper_bound, min_paired_days) from
--policy (default ml-controller/services/r33_auto_promotion_policy.json; never hardcoded), verifies
--nonregression-sha256 plus cohort and bundle bindings, and recomputes every series's HAC upper bound.
Any upper bound < min_upper_bound writes --out/nonregression.json, prints the summary, and exits non-zero
with zero cloud writes and no packet.json (no override/bypass flag). Same-cohort recalibration refuses
--nonregression-sha256. activate re-verifies the stored receipt text against the policy thresholds on
every forward step; rollback skips this check for old packets.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
from importlib.machinery import all_suffixes    # before the code dirs shadow the stdlib (dirty check)
import json
import os
from pathlib import Path
import re
import subprocess
import time
import sys
from urllib.parse import quote

REPO = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(REPO / 'ml-controller'), str(REPO / 'tools' / 'release'), str(REPO / 'tools')]
KV_ENDPOINT = 'https://api.cloudflare.com/client/v4/accounts/{account}/storage/kv/namespaces/{namespace}/values/'


def _now():
    return datetime.now(timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')


def _save(path: Path, value, *, exclusive=False):
    with path.open('x' if exclusive else 'w', encoding='utf-8', newline='\n') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write('\n')


def _kv_read(key):
    from services import kv_client
    return kv_client.get_json(key, default=None, strict=True)


def _kv_write(key, value):
    """PUT (or DELETE for None) then read back; KV has no CAS, so callers re-read just before."""
    from runtime_context import request
    url = KV_ENDPOINT.format(account=os.environ['CF_ACCOUNT_ID'], namespace=os.environ['CF_KV_NAMESPACE_ID'])
    result = request(url + quote(key, safe=''), method='DELETE' if value is None else 'PUT', body=value,
                     headers={'Authorization': 'Bearer ' + os.environ['CF_API_TOKEN']})
    if result['http_status'] != 200 or not result['body'].get('success'):
        raise RuntimeError('kv_write_failed:' + key)
    if not _kv_readback_eventually(key, value):
        raise RuntimeError('kv_readback_failed:' + key)


KV_READBACK_WINDOW_SECONDS = 90
KV_READBACK_INTERVAL_SECONDS = 5


def _kv_readback_eventually(key, value, *, read=None, window=KV_READBACK_WINDOW_SECONDS,
                            interval=KV_READBACK_INTERVAL_SECONDS, clock=time.monotonic, sleep=time.sleep):
    """True once the key reads back as `value`. The KV REST read is edge-cached for about a minute
    after the last read and every write here follows a read of the same key, so the first readback
    can return the old value (2026-12-07 kv-config: snapshot index); read again until `window` passed."""
    read = read or _kv_read
    deadline = clock() + window
    while True:
        if read(key) == value:
            return True
        if clock() >= deadline:
            return False
        sleep(interval)


def _snapshot_config(before, after, source):
    """Same Worker snapshot index format as tools/activate_l4_policy.py, so the Worker can restore it."""
    from activate_l4_policy import SNAPSHOT_HASH_JS
    at = datetime.now(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')
    old_hash, new_hash = subprocess.run(['node', '-e', SNAPSHOT_HASH_JS], input=json.dumps([before, after]),
                                        capture_output=True, text=True, check=True).stdout.split()
    snapshot_id = 'trading:config:snapshot:' + at + ':' + new_hash
    meta = {'source': source, 'push_id': source, 'prev_hash': old_hash, 'new_hash': new_hash}
    snapshot = {'config': after, 'meta': meta, 'pushed_at': at}
    entries = _kv_read('trading:config:snapshot_index') or []
    _kv_write(snapshot_id, snapshot)
    _kv_write('trading:config:snapshot_index', [{'id': snapshot_id, 'pushed_at': at, 'source': source,
        'push_id': source, 'hash': new_hash, 'prev_hash': old_hash,
        'bytes': len(json.dumps(snapshot, ensure_ascii=False).encode('utf8'))}, *entries][:100])
    return snapshot_id


def _learning():
    from services.d1_domain_client import client_for_domain
    return client_for_domain('learning')


MIGRATION_0072 = '0072_active8_ensemble_same_cohort_recalibration.sql'


def _require_same_cohort_rows():
    """A recalibration's r33-row step inserts a second object of the live cohort: refuse before any
    write unless learning 0072 is fully in place (the migration tool's own probe for that file)."""
    probe = json.loads((REPO / 'scripts/d1/overrides.json').read_text())['probes']['learning'][MIGRATION_0072]
    rows = _learning().query(probe, [])
    if len(rows) != 1 or rows[0].get('ok') != 1:
        raise RuntimeError('recalibration_needs_learning_migration_0072')


def _bucket():
    from google.cloud import storage
    return storage.Client().bucket(os.environ.get('GCS_BUCKET_NAME') or 'stockvision-models')


def _observe(packet):
    observed = {w['key']: _kv_read(w['key']) for w in packet['writes'].values()}
    learning = _learning()
    rows = learning.query('SELECT * FROM active8_ensemble_artifacts_v1 WHERE artifact_id=?',
                          [packet['ensemble_row']['artifact_id']])
    observed['r33_row'] = rows[0] if rows else None
    pointers = learning.query('SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1', [])
    if len(pointers) != 1:
        raise RuntimeError('ensemble_pointer_cardinality')
    observed['pointer'] = pointers[0]
    return observed


def _local_head():
    return subprocess.check_output(['git', '-C', str(REPO), 'rev-parse', 'HEAD'], text=True).strip()


def _behavior():
    return json.loads((REPO / 'ml-controller/services/native_execution_behavior_release.json').read_text())


# sys.path puts these ahead of the standard library, so an importable file there is executed code.
CODE_DIRS = ('ml-controller', 'tools')


def _checkout_changes(repo=REPO):
    """What makes this checkout differ from its HEAD as executed code.

    Tracked: any staged or unstaged change, and any path hidden from status by
    assume-unchanged / skip-worktree. Untracked, ignored included: any importable file
    (importlib suffixes: .py, .pyc, extension modules) under CODE_DIRS, except bytecode caches
    and dot directories (.venv); also any untracked nested repo or symlink there, which git does not
    expand. Git runs without inherited GIT_* variables or fsmonitor. Other untracked files (the runbook's audits/ inputs and the
    --out packet directory) are not code this tool runs.
    """
    env = {k: v for k, v in os.environ.items() if not k.startswith('GIT_')}    # this checkout, its own index

    def git(*args):
        return [p for p in subprocess.check_output(['git', '-C', str(repo), '-c', 'core.fsmonitor=false', *args],
                                                   env=env).decode('utf-8', 'replace').split('\0') if p]
    # Every -z status entry counts (a rename's source path follows as a bare entry).
    changes = [entry[3:] if entry[2:3] == ' ' else entry for entry in git('status', '--porcelain', '-z', '--untracked-files=no')]
    changes += [entry[2:] for entry in git('ls-files', '-v', '-z') if entry[:1].islower() or entry[:1] == 'S']
    suffixes = tuple(all_suffixes())
    # A nested repo is listed as one 'dir/' entry and a symlink as one path: either can be a package.
    changes += [path for path in git('ls-files', '-z', '--others', '--', *CODE_DIRS)
                if (path.endswith(suffixes + ('/',)) or os.path.islink(repo / path))
                and not any(part == '__pycache__' or part.startswith('.') for part in path.rstrip('/').split('/'))]
    return sorted(set(changes))


def _require_clean_checkout():
    # Before anything from this checkout runs (load_environment holds secrets): HEAD alone does
    # not prove the code, a modified or added module would run instead. Rollback included.
    changes = _checkout_changes()
    if changes:
        raise SystemExit('r33_cutover_checkout_dirty:' + ','.join(changes[:8]) + (',...' if len(changes) > 8 else ''))


def _require_deployed_checkout(release):
    # Validators and the runtime key come from this checkout; they must be the deployed ones.
    local = _local_head()
    if local != release['source_sha']:
        raise SystemExit(f'checkout {local} is not the deployed controller source {release["source_sha"]}')
    _require_clean_checkout()


CONFIG_CHANGES_DIR = REPO / 'tools'


def _config_changes(args, merged):
    """The --config-changes file, or None.

    Every tools/r33_cutover_config_changes_*.json is checked against the live merged config. A file is
    skipped only when all its operations are already live; a pending or partially applied file must be
    the named one or be declined (--no-config-changes), and a file with a bad shape refuses prepare
    either way. The named file must be wholly pending. Forgetting a file would leave its paths out of
    the cutover without an error."""
    from services.r33_switch import config_changes_state
    named, declined = getattr(args, 'config_changes', None), getattr(args, 'no_config_changes', False)
    if named and declined:
        raise SystemExit('--config-changes and --no-config-changes are exclusive')

    def state(path):
        try:
            changes = json.loads(path.read_text())
            return changes, config_changes_state(merged, changes)
        except Exception as error:    # unreadable, not JSON, or a bad shape: fail closed, naming the file
            raise SystemExit(f'config_changes_invalid:{path.name}:{error}') from error

    named_path = named.resolve() if named else None
    unhandled = []
    for path in sorted(CONFIG_CHANGES_DIR.glob('r33_cutover_config_changes_*.json')):
        if path.resolve() == named_path:
            continue
        _, found = state(path)
        if found != 'applied':
            unhandled.append(path.name + ('' if found == 'pending' else '(partially_applied)'))
    if named:
        changes, found = state(named)
        if found != 'pending':
            raise SystemExit(f'config_changes_not_pending:{named.name}:{found}')
        if unhandled:
            raise SystemExit('config_changes_pending_not_named:' + ','.join(unhandled)
                             + ' (one --config-changes per cutover; apply or remove the other file first)')
        return changes
    if unhandled and not declined:
        raise SystemExit('config_changes_pending:' + ','.join(unhandled)
                         + ' (pass --config-changes FILE or --no-config-changes)')
    return None


def _worker_live_sha():
    """The live Worker's provenance sourceSha (deploy_units.LIVE), '' when unreadable or not a SHA.
    Read here rather than through deploy_units.live_sha, whose warning is CD wording ("deploying it")."""
    import urllib.request
    from deploy_units import LIVE, SHA
    url, path = LIVE['worker']
    try:
        request = urllib.request.Request(url, headers={'Cache-Control': 'no-cache', 'User-Agent': 'stockvision-r33-cutover'})
        with urllib.request.urlopen(request, timeout=15) as response:
            value = json.load(response)
        for key in path:
            value = value[key]
        if not (isinstance(value, str) and SHA.match(value)):
            raise ValueError(f'not a commit SHA: {value!r}')
    except Exception as error:
        print(f'worker live version unreadable ({error}); the kv-config step is refused and writes nothing',
              file=sys.stderr)
        return ''
    return value


def _worker_unit_unchanged(old, new):
    """old is in new's history and no Worker unit input changed between them (deploy_units skips such a deploy)."""
    from deploy_units import git as repo_git, is_ancestor, touched_units
    return is_ancestor(old, new) and not touched_units(repo_git('diff', '--name-only', old, new).splitlines())['worker']


def _worker_check(source_sha):
    """Read-only: whether the live Worker serves this controller source's Worker unit (the same SHA, or an
    older main commit with an unchanged Worker unit). The Worker merges the raw value kv-config writes."""
    live = _worker_live_sha()
    serves = live == source_sha or bool(live and _worker_unit_unchanged(live, source_sha))
    return {'live_worker_sha': live or 'unreadable', 'controller_source_sha': source_sha, 'serves_source': serves,
            'kv_config_blocked': not serves}


def _require_worker_serves(source_sha):
    """Before kv-config writes: an unreadable or different Worker unit is refused; nothing is written."""
    check = _worker_check(source_sha)
    if check['kv_config_blocked']:
        raise RuntimeError('worker_not_the_deployed_source:' + check['live_worker_sha'])
    return check['live_worker_sha']


def _load_nonregression_thresholds(args):
    """Fail-closed read of non-regression thresholds from --policy or default policy file."""
    from services.r33_degradation_check import DEFAULT_AUTO_PROMOTION_POLICY_PATH, load_l3_policy_thresholds
    policy_path = getattr(args, 'policy', None) or DEFAULT_AUTO_PROMOTION_POLICY_PATH
    path = Path(policy_path)
    if not path.is_file():
        raise RuntimeError(f'r33_switch:nonregression_policy_missing:{path}')
    try:
        thresholds, _ = load_l3_policy_thresholds(path)
    except Exception as exc:
        raise RuntimeError(f'r33_switch:nonregression_policy_invalid:{path}:{exc}') from exc
    if thresholds is None:
        raise RuntimeError(f'r33_switch:nonregression_policy_missing:{path}')
    return thresholds


def _live_bundle_serving_models(bucket, live_cohort_id: str) -> list[str]:
    """Fail-closed extraction of live serving model list from the live cohort's sealed bundle.json."""
    from services.alpha_model_roster import r33_slot_order, validate_r33_roster
    from services.r33_degradation_check import extract_serving_model_order
    from services.r33_monthly_lifecycle import BUNDLE_PREFIX

    live_bundle_path = f'{BUNDLE_PREFIX}/{live_cohort_id}/bundle.json'
    blob = bucket.blob(live_bundle_path)
    try:
        if hasattr(blob, 'exists') and not blob.exists():
            raise RuntimeError('r33_switch:live_bundle_missing:' + live_bundle_path)
        live_bundle = json.loads(blob.download_as_bytes().decode('utf-8'))
    except RuntimeError:
        raise
    except Exception as exc:
        raise RuntimeError('r33_switch:live_bundle_missing:' + live_bundle_path) from exc
    if not isinstance(live_bundle, dict):
        raise RuntimeError('r33_switch:live_bundle_serving_models_invalid')

    cal_order = (live_bundle.get('calibration') or {}).get('model_order')
    art_dict = live_bundle.get('artifacts')
    cal_models = list(extract_serving_model_order(live_bundle)) if cal_order else None
    art_models = (
        list(validate_r33_roster(r33_slot_order(list(art_dict.keys()))))
        if isinstance(art_dict, dict) and art_dict
        else None
    )
    if cal_models is not None and art_models is not None and cal_models != art_models:
        raise RuntimeError('r33_switch:live_bundle_serving_models_mismatch')
    models = cal_models if cal_models is not None else art_models
    if not models:
        raise RuntimeError('r33_switch:live_bundle_serving_models_missing')
    return models


def prepare(args):
    _require_clean_checkout()
    from runtime_context import load_environment
    release = load_environment()
    _require_deployed_checkout(release)
    from services import r33_switch
    from services.active8_paper_admission import KEY, verify_active_approval
    from services.d1_domain_client import client_for_domain
    from services.r33_crossfit_serving import estimator_of, rebuild_and_check, table_bytes, table_name
    from services.r33_probability_table import prepare_probability_table, probability_table_summary
    from services.r33_ensemble import round_trip_cost
    from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
    from services.r33_monthly_lifecycle import BUNDLE_PREFIX, full_fit_label_known_max
    from services.worker_config_client import load_active_trading_config
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    if (out / 'packet.json').exists():
        raise SystemExit('packet.json exists; start a new --out')
    raw, old_admission = _kv_read('trading:config'), _kv_read(KEY)
    merged = load_active_trading_config()
    config_changes = _config_changes(args, merged)
    prior = verify_active_approval(old_admission)
    runtime_key = _behavior()['runtime_admission']
    pointers = _learning().query('SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1', [])
    heads = client_for_domain('paper').query('SELECT plan_id FROM l4_portfolio_head_v1 WHERE account_id=1', [])
    if len(pointers) != 1 or len(heads) != 1:
        raise RuntimeError('pointer_or_plan_head_cardinality')
    bucket = _bucket()
    bundle_raw = bucket.blob(args.bundle_path).download_as_bytes()
    bundle_sha256 = hashlib.sha256(bundle_raw).hexdigest()
    bundle = json.loads(bundle_raw)
    oof_checks_report = r33_switch.check_oof_checks_report(
        bucket.blob(bundle['oof_checks']['path']).download_as_bytes(), bundle)
    nonregression_sha256 = getattr(args, 'nonregression_sha256', None)
    nonregression_raw = None
    nonregression_provenance_raw = None
    live_serving_models = None
    nonregression_thresholds = None
    if pointers[0]['cohort_id'] != bundle['cohort_id']:
        nonregression_thresholds = _load_nonregression_thresholds(args)
        if not (isinstance(nonregression_sha256, str) and len(nonregression_sha256) == 64
                and all(ch in '0123456789abcdef' for ch in nonregression_sha256)):
            raise RuntimeError('r33_switch:nonregression_sha256_required')
        nr_path = r33_switch.nonregression_path(bundle['cohort_id'])
        nr_blob = bucket.blob(nr_path)
        try:
            if hasattr(nr_blob, 'exists') and not nr_blob.exists():
                raise RuntimeError('r33_switch:nonregression_receipt_missing:' + nr_path)
            nonregression_raw = nr_blob.download_as_bytes()
        except RuntimeError:
            raise
        except Exception as exc:
            raise RuntimeError('r33_switch:nonregression_receipt_missing:' + nr_path) from exc
        prov_path = r33_switch.nonregression_provenance_path(bundle['cohort_id'])
        prov_blob = bucket.blob(prov_path)
        try:
            if hasattr(prov_blob, 'exists') and not prov_blob.exists():
                raise RuntimeError('r33_switch:nonregression_provenance_missing:' + prov_path)
            nonregression_provenance_raw = prov_blob.download_as_bytes()
        except RuntimeError:
            raise
        except Exception as exc:
            raise RuntimeError('r33_switch:nonregression_provenance_missing:' + prov_path) from exc
        live_serving_models = _live_bundle_serving_models(bucket, pointers[0]['cohort_id'])
        nr_record = r33_switch.check_nonregression_receipt(
            nonregression_raw,
            expected_sha256=nonregression_sha256,
            cohort_id=bundle['cohort_id'],
            bundle_sha256=bundle_sha256,
            roster=sorted(bundle['artifacts']),
            hac_level=nonregression_thresholds['hac_level'],
            min_upper=nonregression_thresholds['min_upper_bound'],
            min_paired_days=nonregression_thresholds['min_paired_days'],
            recipe_bh_q=nonregression_thresholds['recipe_bh_q'],
            recipe_net_excess_insufficient=nonregression_thresholds['recipe_net_excess_insufficient'],
        )
        nr_prov = r33_switch.check_nonregression_provenance(
            nonregression_provenance_raw,
            series_sha256=nr_record['sha256'],
            cohort_id=bundle['cohort_id'],
            prev_cohort_id=pointers[0]['cohort_id'],
            serving_models=live_serving_models,
        )
        nr_record['provenance'] = nr_prov
        _save(out / 'nonregression.json', nr_record, exclusive=True)
        print(json.dumps({
            'nonregression_path': nr_record['path'],
            'nonregression_sha256': nr_record['sha256'],
            'provenance_path': nr_prov['path'],
            'provenance_sha256': nr_prov['sha256'],
            'prev_cohort_id': nr_prov['prev_cohort_id'],
            'serving_models': nr_prov['serving_models'],
            'would_block_cutover': nr_record['would_block_cutover'],
            'blocking': nr_record['blocking'],
            'undetermined': nr_record['undetermined'],
            'raw_upper_below_zero': nr_record['raw_upper_below_zero'],
            'members_without_recipe': nr_record['members_without_recipe'],
            'metrics': nr_record['metrics'],
        }, ensure_ascii=False))
        if nr_record['would_block_cutover']:
            raise SystemExit('r33_switch:nonregression_would_block_cutover:' + ','.join(nr_record['blocking']))
    elif nonregression_sha256 is not None:
        raise RuntimeError('r33_switch:nonregression_receipt_without_a_new_cohort')
    # The bundle's artifacts are full-fit deployment models, attested in deployment_fit.
    labels, invalid = {}, {}
    for name, item in sorted(bundle['artifacts'].items()):
        try:
            labels[name] = full_fit_label_known_max(json.loads(bucket.blob(item['metadata_path']).download_as_text()),
                                                    model_name=name, knowledge_cutoff_date=bundle['knowledge_cutoff_date'],
                                                    pit_certification_sha256=bundle['oof_checks'].get('pit_certification_sha256'))
        except ValueError as exc:
            invalid[name] = str(exc)
    if invalid or not labels:
        raise RuntimeError('r33_artifact_label_attestation_invalid:' + json.dumps(invalid, sort_keys=True))
    serving_table = json.loads(args.serving_table.read_bytes())
    # B-7: the table must be the one the archived OOF and pool receipt rebuild, byte for byte
    # (not only a file whose labels match); B-1: its sanity at the serving round trip.
    rebuilt, sanity = rebuild_and_check(bundle, bucket=bucket, ops_query=client_proxy_for_domain(D1DataDomain.OPS).query,
                                        round_trip_cost=round_trip_cost(merged['fees']),
                                        estimator=estimator_of(serving_table), admission_of=serving_table)
    if table_bytes(rebuilt) != table_bytes(serving_table):
        raise RuntimeError('serving_table_not_rebuilt_from_archived_oof')
    if not sanity['passed']:
        raise RuntimeError('serving_curve_sanity_failed:' + json.dumps(sanity, default=str))
    stored = bucket.blob(f"{BUNDLE_PREFIX}/{bundle['cohort_id']}/{table_name(estimator_of(serving_table))}")
    if stored.exists() and stored.download_as_bytes() != table_bytes(serving_table):
        raise RuntimeError('stored_serving_table_differs')
    # The object the live pointer names (a same-cohort cutover is checked against it).
    live_rows = _learning().query('SELECT payload_json, payload_checksum FROM active8_ensemble_artifacts_v1 '
                                  'WHERE artifact_id=?', [pointers[0]['artifact_id']])
    live_ensemble = json.loads(live_rows[0]['payload_json']) if len(live_rows) == 1 else None
    if live_ensemble is not None and live_ensemble.get('payload_checksum') != live_rows[0]['payload_checksum']:
        raise RuntimeError('live_ensemble_row_checksum_mismatch')
    if pointers[0]['cohort_id'] == bundle['cohort_id']:
        _require_same_cohort_rows()
    recalibration_approval = (json.loads(args.recalibration_approval.read_text())
                              if getattr(args, 'recalibration_approval', None) else None)
    probability_table = prepare_probability_table(
        bundle=bundle,
        bundle_path=args.bundle_path,
        serving_table=serving_table,
        bucket=bucket,
        ops_query=client_proxy_for_domain(D1DataDomain.OPS).query,
    )
    packet = r33_switch.prepare(
        raw_config=raw, merged_config=merged, prior=prior, old_admission=old_admission, pointer=pointers[0],
        current_plan_id=heads[0]['plan_id'], bundle=bundle, bundle_path=args.bundle_path,
        bundle_sha256=bundle_sha256, serving_table=serving_table,
        training_label_known_max=max(labels.values()), source_evidence=json.loads(args.source_evidence.read_text()),
        exit_rules={'swingHardStopPct': args.swing_hard_stop_pct, 'swingMaxHoldSessions': args.swing_max_hold_sessions},
        business_date=args.business_date, effective_signal_date=args.effective_signal_date,
        wei_approval=json.loads(args.wei_approval.read_text()), source_reference=args.source_reference,
        approved_at=_now(), runtime_key=runtime_key, runtime_before=_kv_read(runtime_key),
        archive_uri=f'gs://{bucket.name}/{args.bundle_path}', serving_sanity=sanity, oof_checks_report=oof_checks_report,
        now=datetime.now(timezone.utc), live_ensemble=live_ensemble, recalibration_approval=recalibration_approval,
        config_changes=config_changes, nonregression_receipt=nonregression_raw,
        nonregression_sha256=nonregression_sha256, nonregression_thresholds=nonregression_thresholds,
        nonregression_provenance=nonregression_provenance_raw, live_serving_models=live_serving_models,
        probability_table=probability_table)
    if _kv_read('trading:config') != raw or _kv_read(KEY) != old_admission:
        raise RuntimeError('configuration_changed_during_prepare')
    packet['controller_source_sha'] = release['source_sha']
    packet['serving_table_stored'] = stored.exists()
    r33_switch.seal(packet)
    extreme_vol_preflight = _check_extreme_vol_admission(
        serving_table, merged_config=packet['approval']['configuration']['trading_config'])
    _save(out / 'packet.json', packet, exclusive=True)
    print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'packet_checksum': packet['packet_checksum'],
                      'ensemble_artifact_id': packet['ensemble']['artifact_id'],
                      'economics_change_scope': packet['approval']['approved_r33_cutover']['economics_change_scope'],
                      'roster': packet['roster'], 'serving_sanity': {k: sanity[k] for k in ('passed', 'reasons', 'top_block_mean_excess')},
                      'recalibration': packet['recalibration'] and {k: packet['recalibration'][k] for k in ('from', 'to')},
                      'config_changes': packet['config_changes'],
                      'probability_table': probability_table_summary(packet.get('probability_table')),
                      'extreme_vol_admission': extreme_vol_preflight,
                      'steps': list(r33_switch.STEPS)}))


_URL_RE = re.compile(r'(?:https?|gs)://\S+', re.IGNORECASE)


def _format_prob_failure(exc: Exception, *, bucket_name: str | None = None) -> str:
    """Format a probability-table upload/readback error for receipt & stderr, redacting bucket/URL."""
    detail = _URL_RE.sub('<redacted-url>', str(exc))
    if isinstance(bucket_name, str) and len(bucket_name) >= 3:
        detail = re.sub(rf'(?<![A-Za-z0-9_-]){re.escape(bucket_name)}(?![A-Za-z0-9_-])', '<redacted-bucket>', detail)
    prefix = f'{type(exc).__name__}: ' if detail else type(exc).__name__
    return f'failed:{(prefix + detail)[:200]}'


def _execute(step, packet, observed):
    """One step's write and readback. Returns the receipt fields."""
    from services import r33_switch
    from services.active8_paper_admission import verify_active_approval
    if step in packet['writes']:
        write = packet['writes'][step]
        receipt = {}
        if _kv_read(write['key']) != write['before']:
            raise RuntimeError('live_value_changed_before_write:' + write['key'])
        if step == 'kv-config':
            receipt['worker_source_sha'] = _require_worker_serves(packet['controller_source_sha'])
            receipt['snapshot_id'] = _snapshot_config(write['before'], write['after'],
                                                      'r33_cutover_' + packet['packet_checksum'][:16])
            if _kv_read(write['key']) != write['before']:
                raise RuntimeError('live_value_changed_before_write:' + write['key'])
        _kv_write(write['key'], write['after'])
        if step == 'kv-config':
            from services.paired_nav_journal import digest
            from services.worker_config_client import load_active_trading_config
            if digest(load_active_trading_config()) != digest(packet['approval']['configuration']['trading_config']):
                # The KV value is written; the Worker can serve the old value for about a minute.
                # Every later step re-checks the merged config, so re-run the next step after that.
                raise RuntimeError('worker_merged_config_not_the_granted_config')
            receipt['e7_followup'] = packet['e7_followup']
        if step == 'grant':
            from services.paired_nav_journal import digest
            if digest(verify_active_approval(packet['admission'])) != digest(packet['approval']):
                raise RuntimeError('active_grant_not_the_cutover_grant')
        return receipt
    if step == 'r33-row':
        from services.r33_crossfit_serving import table_bytes
        bucket = _bucket()
        path = packet['approval']['approved_r33_cutover']['calibration']['serving_table_path']
        blob, body = bucket.blob(path), table_bytes(packet['serving_table'])
        from google.api_core.exceptions import PreconditionFailed
        try:
            blob.upload_from_string(body, content_type='application/json', if_generation_match=0)
        except PreconditionFailed:
            pass
        if blob.download_as_bytes() != body:
            raise RuntimeError('stored_serving_table_differs')
        receipt = {'serving_table_path': path}
        prob_entry = packet.get('probability_table')
        if isinstance(prob_entry, dict) and 'payload' in prob_entry:
            try:
                from services.r33_probability_table import table_bytes as prob_table_bytes
                prob_path = prob_entry['path']
                prob_blob, prob_body = bucket.blob(prob_path), prob_table_bytes(prob_entry['payload'])
                try:
                    prob_blob.upload_from_string(prob_body, content_type='application/json', if_generation_match=0)
                except PreconditionFailed:
                    pass
                if prob_blob.download_as_bytes() != prob_body:
                    raise RuntimeError('stored_probability_table_differs')
                receipt['probability_table_path'] = prob_path
            except Exception as exc:  # noqa: BLE001 - diagnostic column must never stall r33-row cutover
                reason = _format_prob_failure(exc, bucket_name=getattr(bucket, 'name', None))
                receipt['probability_table'] = reason
                print(f'warning: probability table upload failed ({reason}); continuing r33-row D1 INSERT',
                      file=sys.stderr)
        elif isinstance(prob_entry, dict) and prob_entry.get('error'):
            receipt['probability_table'] = f"skipped:{prob_entry['error']}"
        else:
            receipt['probability_table'] = 'skipped:absent'
        row = packet['ensemble_row']
        columns = list(row)
        _learning().execute(
            f"INSERT INTO active8_ensemble_artifacts_v1 ({','.join(columns)},state,production_effect) "
            f"VALUES ({','.join('?' for _ in columns)},'candidate',0) ON CONFLICT(artifact_id) DO NOTHING",
            [row[c] for c in columns])
        if r33_switch.step_states(packet, _observe(packet))['r33-row'] != 'done':
            raise RuntimeError('r33_row_readback_mismatch')
        return receipt
    if step == 'promotion':
        return _promote(packet, confirm=True)
    raise RuntimeError('unknown_step:' + step)


def _promote(packet, *, confirm):
    from services.model_artifact_registry import (list_champion_pointers,
                                                  run_active8_ensemble_bundle_promotion_controller)
    row = packet['ensemble_row']
    registry = _learning().query("SELECT * FROM model_artifact_registry WHERE training_run_id=? "
                                 "AND candidate_type='oof_full_fit_release'", [row['training_run_id']])
    result = run_active8_ensemble_bundle_promotion_controller(
        training_run_id=row['training_run_id'], registry_rows=registry, d1_pointers=list_champion_pointers(),
        ensemble_artifact_id=row['artifact_id'], ensemble_payload_checksum=row['payload_checksum'],
        evaluation_business_date=packet['admission']['business_date'], paper_admission=packet['admission'],
        confirm=confirm, reason='r33_cutover')
    result.pop('artifacts', None)
    if confirm and result.get('status') != 'ok':
        raise RuntimeError('promotion_not_committed:' + str(result.get('decision')))
    return result


def activate(args, *, undo):
    _require_clean_checkout()
    from runtime_context import load_environment
    release = load_environment()
    from services import r33_switch
    out = args.out.resolve()
    packet = json.loads((out / 'packet.json').read_text())
    from services.paired_nav_journal import digest
    nonregression_thresholds = None
    if not undo and packet['baseline_pointer']['cohort_id'] != packet['ensemble']['cohort_id']:
        nonregression_thresholds = _load_nonregression_thresholds(args)
    r33_switch.validate_packet(
        packet, now=datetime.now(timezone.utc), rollback=undo,
        nonregression_thresholds=nonregression_thresholds,
    )
    # Forward steps need the controller the packet was prepared against. A rollback only
    # restores the recorded `before` values, so it stays available across a new release.
    if not undo:
        _require_deployed_checkout(release)
        if release['source_sha'] != packet['controller_source_sha']:
            raise SystemExit('deployed controller source changed since prepare; prepare a new packet')
        if packet['writes']['grant']['key'] != _behavior()['runtime_admission']:
            raise SystemExit('grant key is not the deployed runtime_admission key')
        _check_extreme_vol_admission(
            packet['serving_table'], merged_config=packet['approval']['configuration']['trading_config'])
    observed = _observe(packet)
    step, states = (r33_switch.rollback_step if undo else r33_switch.next_step)(packet, observed)
    if step != args.step:
        raise SystemExit(f'--step {args.step} is not the {"last done" if undo else "next"} step ({step}); states={states}')
    if not undo and step == 'kv-config':
        # The grant being replaced must be the one KV serves now, for the live config and pointer.
        from services.active8_paper_admission import verify_active_approval
        from services.worker_config_client import load_active_trading_config
        old = packet['writes']['admission']['before']
        r33_switch.check_prior(packet['approval']['prior_runtime_approval'], live_prior=verify_active_approval(old),
                               merged_config=load_active_trading_config(), admission=old,
                               pointer=observed['pointer'])
        if packet.get('recalibration') is not None:
            _require_same_cohort_rows()
    if not undo and step != 'kv-config':
        # A step whose post-write check failed still reads as done; its effect is re-checked here.
        from services.worker_config_client import load_active_trading_config
        if digest(load_active_trading_config()) != digest(packet['approval']['configuration']['trading_config']):
            raise RuntimeError('worker_merged_config_not_the_granted_config')
        if step in ('r33-row', 'promotion'):
            from services.active8_paper_admission import verify_active_approval
            if digest(verify_active_approval(packet['admission'])) != digest(packet['approval']):
                raise RuntimeError('active_grant_not_the_cutover_grant')
    if undo and step == 'promotion':
        raise SystemExit('promotion rollback is the atomic publisher run for the prior ensemble under its own '
                         'admission (Wei go); this tool does not republish an older pointer.')
    # A rollback writes the recorded `before`; a kv-config `before` without the swing exit fields
    # (pre-R33 packets) needs them named on the command line (r33_switch.rollback_value).
    restore_exit = _rollback_exit_rules(args) if undo else None
    restored = r33_switch.rollback_value(packet, step, restore_exit) if undo else None
    plan = {'mode': 'execute' if args.execute else 'dry_run', 'action': 'rollback' if undo else 'activate',
            'step': step, 'states': states, 'controller_source': release['source_sha'],
            'packet_controller_source': packet['controller_source_sha'], 'packet_checksum': packet['packet_checksum']}
    if step in packet['writes']:
        write = packet['writes'][step]
        before, after = (write['after'], restored) if undo else (write['before'], write['after'])
        plan['write'] = {'key': write['key'], 'from_checksum': digest(before), 'to_checksum': digest(after)}
        if restore_exit is not None:
            plan['write']['restored_exit_rules'] = restore_exit
    elif step == 'r33-row':
        plan['write'] = {'table': 'active8_ensemble_artifacts_v1', 'artifact_id': packet['ensemble_row']['artifact_id'],
                         'action': 'delete_candidate' if undo else 'insert_candidate'}
    stem = f"{'rollback' if undo else 'activate'}-{step}"
    if not args.execute:
        if step == 'promotion':
            plan['publisher_dry_run'] = _promote(packet, confirm=False)
        if not undo and step == 'kv-config':
            # The check --execute runs before writing (_require_worker_serves), shown here read-only.
            plan['worker_check'] = _worker_check(packet['controller_source_sha'])
        _save(out / (stem + '-dry-run.json'), plan)
        print(json.dumps(plan, default=str))
        publisher = plan.get('publisher_dry_run')
        if publisher is not None and (publisher.get('status') != 'dry_run' or publisher.get('can_promote') is not True):
            # The plan is saved for inspection; a blocked publisher must not read as a passing dry-run.
            raise SystemExit('publisher_dry_run_not_promotable:' + str(publisher.get('decision')))
        if plan.get('worker_check', {}).get('kv_config_blocked'):
            # Likewise: --execute would refuse this step before writing.
            raise SystemExit('worker_check_blocks_kv_config:' + plan['worker_check']['live_worker_sha'])
        return
    receipt = {**plan, 'started_at': _now(), 'status': 'writing'}
    # A step can run again after its rollback; each run keeps its own receipt.
    receipt_path = out / f"{stem}-{len(list(out.glob(stem + '-*-receipt.json'))) + 1:02d}-receipt.json"
    _save(receipt_path, receipt, exclusive=True)
    if not undo:
        receipt.update(_execute(step, packet, observed))
    elif step in packet['writes']:
        write = packet['writes'][step]
        if _kv_read(write['key']) != write['after']:
            raise RuntimeError('live_value_changed_before_rollback:' + write['key'])
        if step == 'kv-config':
            receipt['snapshot_id'] = _snapshot_config(write['after'], restored,
                                                      'r33_cutover_rollback_' + packet['packet_checksum'][:16])
        _kv_write(write['key'], restored)
        if step == 'kv-config':
            from services.worker_config_client import load_active_trading_config
            prior = packet['approval']['prior_runtime_approval']['configuration']['trading_config']
            if digest(load_active_trading_config()) != digest(r33_switch.rollback_merged_config(prior, restore_exit)):
                raise RuntimeError('worker_merged_config_not_the_prior_config')
            if restore_exit is not None:
                # The prior grant names a config without these fields: Paper serving (exact config digest)
                # stays closed until a new grant names the restored config.
                receipt['followup'] = ('prior runtime grant does not name the restored exit rules; Paper serving '
                                       'fails closed until a new grant for the restored config (Wei go)')
    else:
        _learning().execute("DELETE FROM active8_ensemble_artifacts_v1 WHERE artifact_id=? AND state='candidate' "
                            "AND production_effect=0", [packet['ensemble_row']['artifact_id']])
        if _observe(packet)['r33_row'] is not None:
            raise RuntimeError('r33_row_not_removed')
    receipt.update(status='written_readback_verified', completed_at=_now())
    _save(receipt_path, receipt)
    summary = {k: receipt[k] for k in ('status', 'action', 'step')}
    for k in ('probability_table', 'probability_table_path'):
        if k in receipt:
            summary[k] = receipt[k]
    print(json.dumps(summary))


def _check_extreme_vol_admission(serving_table: dict, *, merged_config: dict) -> dict:
    """Fail closed when serving_table's extreme-vol gate has wrong schema/vol_definition,
    status != 'valid', or config mismatch (Card #1015 SA #2)."""
    from services.alpha_framework import raw_alpha_framework
    from services.l4_extreme_vol_admission import SCHEMA, VOL_DEFINITION, cutover_preflight
    from services.r33_ensemble import round_trip_cost

    preflight = cutover_preflight(
        serving_table,
        policy=raw_alpha_framework(merged_config),
        round_trip_cost=round_trip_cost(merged_config['fees']),
    )
    gate = serving_table.get('extreme_vol_admission')
    gate_schema = gate.get('schema_version') if isinstance(gate, dict) else None
    gate_vol_def = gate.get('vol_definition') if isinstance(gate, dict) else None
    preflight = {
        **preflight,
        'schema_version': gate_schema,
        'expected_schema_version': SCHEMA,
        'vol_definition': gate_vol_def,
        'expected_vol_definition': VOL_DEFINITION,
        'price_basis': (gate.get('price_receipt') or {}).get('price_basis') if isinstance(gate, dict) else None,
        'checksum': gate.get('checksum') if isinstance(gate, dict) else None,
    }
    errors: list[str] = []
    if gate_schema != SCHEMA:
        errors.append(f'schema_mismatch:{gate_schema}!={SCHEMA}')
    if gate_vol_def != VOL_DEFINITION:
        errors.append('vol_definition_mismatch')
    if preflight.get('status') != 'valid':
        errors.append(f"status={preflight.get('status')}:reason={preflight.get('reason')}")
    if not preflight.get('params_valid'):
        errors.append('params_invalid')
    elif not preflight.get('params_match'):
        errors.append('params_mismatch')
    if not preflight.get('round_trip_cost_match'):
        errors.append('round_trip_cost_mismatch')
    if errors:
        print(json.dumps({
            'status': 'blocked_extreme_vol_admission',
            'cloud_writes': 0,
            'extreme_vol_admission': preflight,
            'errors': errors,
        }, ensure_ascii=False))
        raise SystemExit('r33_switch:extreme_vol_admission_invalid:' + ','.join(errors))
    return preflight


def prebuild_table(args):
    """Build and verify a cohort's v4 serving table locally BEFORE deploying the new controller
    (Card #1015 SA #1). Clean checkout required; deployed SHA intentionally NOT required; 0 cloud writes."""
    _require_clean_checkout()
    local_head = _local_head()
    from runtime_context import load_environment
    release = load_environment()
    from services.alpha_framework import raw_alpha_framework
    from services.d1_domain_client import D1DataDomain, client_proxy_for_domain
    from services.l4_extreme_vol_admission import params_from_policy
    from services.r33_calibration_job import pool_score_table
    from services.r33_crossfit_serving import (
        HINGE_ESTIMATOR, build_serving_table, load_admission_prices, load_bundle_inputs,
        rebuild_and_check, serving_curve_sanity, table_bytes, table_name,
    )
    from services.r33_ensemble import round_trip_cost
    from services.r33_monthly_lifecycle import validated_round_trip_cost
    from services.trading_config_loader import load_merged_trading_config_with_contract

    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    target = out / table_name(HINGE_ESTIMATOR)
    if target.exists():
        raise SystemExit(f'serving_table_exists:{target}; start a new --out')

    bucket = _bucket()
    bundle = json.loads(bucket.blob(args.bundle_path).download_as_bytes())
    ops_query = client_proxy_for_domain(D1DataDomain.OPS).query
    source, oof, pool = load_bundle_inputs(bundle, bucket=bucket, ops_query=ops_query)

    loaded = load_merged_trading_config_with_contract()
    if loaded.contract.degraded:
        raise RuntimeError('r33_gate_cost_contract_degraded:' + str(loaded.contract.source))
    validated_round_trip_cost(loaded.config.get('fees'))
    cost = round_trip_cost(loaded.config['fees'])
    prices, receipt = load_admission_prices(bundle, bucket=bucket, oof=oof)
    admission = dict(
        prices=prices,
        price_receipt=receipt,
        round_trip_cost=cost,
        params=params_from_policy(raw_alpha_framework(loaded.config)),
    )
    serving_table = build_serving_table(
        source=source, oof=oof, pool_by_date=pool, estimator=HINGE_ESTIMATOR, admission=admission)
    sanity = serving_curve_sanity(
        serving_table,
        table=pool_score_table(oof, pool, models=source['model_order'], variant=source['variant']),
        round_trip_cost=cost,
    )
    if not sanity['passed']:
        print(json.dumps({
            'status': 'serving_curve_sanity_failed',
            'cloud_writes': 0,
            'sanity': sanity,
        }, ensure_ascii=False, default=str))
        raise SystemExit('r33_switch:serving_curve_sanity_failed:' + ','.join(sanity['reasons']))

    rebuilt, _ = rebuild_and_check(
        bundle, bucket=bucket, ops_query=ops_query, round_trip_cost=cost,
        estimator=HINGE_ESTIMATOR, admission_of=serving_table)
    raw_bytes = table_bytes(serving_table)
    if table_bytes(rebuilt) != raw_bytes:
        raise RuntimeError('serving_table_not_rebuilt_from_archived_oof')

    extreme_vol_preflight = _check_extreme_vol_admission(serving_table, merged_config=loaded.config)
    with target.open('xb') as handle:
        handle.write(raw_bytes)
    print(json.dumps({
        'status': 'prebuilt_locally',
        'cloud_writes': 0,
        'local_head_sha': local_head,
        'deployed_controller_sha': release.get('source_sha'),
        'bundle_path': args.bundle_path,
        'serving_table_path': str(target),
        'payload_checksum': serving_table['payload_checksum'],
        'byte_identical': True,
        'sanity': {k: sanity[k] for k in ('passed', 'reasons', 'top_block_mean_excess')},
        'extreme_vol_admission': extreme_vol_preflight,
    }, ensure_ascii=False))


def _rollback_exit_rules(args):
    stop, age = getattr(args, 'swing_hard_stop_pct', None), getattr(args, 'swing_max_hold_sessions', None)
    if stop is None and age is None:
        return None
    if stop is None or age is None:
        raise SystemExit('rollback needs both --swing-hard-stop-pct and --swing-max-hold-sessions, or neither')
    return {'swingHardStopPct': stop, 'swingMaxHoldSessions': age}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('command', choices=('prebuild-table', 'prepare', 'activate', 'rollback'))
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--step', help='activate/rollback: the step to run (must be the next / last done one)')
    parser.add_argument('--execute', action='store_true')
    parser.add_argument('--bundle-path', help='r33/monthly_candidates/<cohort>/bundle.json')
    parser.add_argument('--serving-table', type=Path, help='local output of r33_crossfit_serving --out')
    parser.add_argument('--source-evidence', type=Path, help='engineering evidence JSON (evidence_files checksums)')
    parser.add_argument('--wei-approval', type=Path, help='{approved, scope, approved_at, source_reference}')
    parser.add_argument('--recalibration-approval', type=Path,
                        help='prepare, same cohort only: Wei approval of the estimator swap (r33-recalibration-approval-v1)')
    parser.add_argument('--nonregression-sha256',
                        help='64 hex；換 cohort 時必填，值來自 Wei go cutover 那題 AQ')
    parser.add_argument('--policy', type=Path, default=None,
                        help='non-regression 門檻 policy JSON 路徑（預設 ml-controller/services/r33_auto_promotion_policy.json）')
    parser.add_argument('--config-changes', type=Path,
                        help='prepare: a reviewed r33-cutover-config-changes-v1 file (e.g. tools/archive/r33_cutover_config_changes_20261207.json)')
    parser.add_argument('--no-config-changes', action='store_true',
                        help='prepare: decline a pending tools/r33_cutover_config_changes_*.json (otherwise refused)')
    parser.add_argument('--source-reference')
    parser.add_argument('--business-date')
    parser.add_argument('--effective-signal-date')
    # No defaults: these are trading:config.exit values whose owner is KV (NEW-H1d). prepare: the
    # cutover's values. rollback --step kv-config of a packet whose `before` lacks them (pre-R33):
    # the values written back (-0.08 / 20 restores the pre-R33 ORL exit), shown in the dry-run.
    parser.add_argument('--swing-hard-stop-pct', type=float)
    parser.add_argument('--swing-max-hold-sessions', type=int)
    args = parser.parse_args()
    if args.command == 'prebuild-table':
        if not args.bundle_path:
            raise SystemExit('prebuild-table needs --bundle-path')
        prebuild_table(args)
    elif args.command == 'prepare':
        needed = ('bundle_path', 'serving_table', 'source_evidence', 'wei_approval', 'source_reference',
                  'business_date', 'effective_signal_date', 'swing_hard_stop_pct', 'swing_max_hold_sessions')
        missing = [n for n in needed if getattr(args, n) is None]
        if missing:
            raise SystemExit('prepare needs --' + ', --'.join(m.replace('_', '-') for m in missing))
        prepare(args)
    else:
        if not args.step:
            raise SystemExit(args.command + ' needs --step')
        activate(args, undo=args.command == 'rollback')


if __name__ == '__main__':
    main()
