"""L4 policy v2 activation for Paper; run explicitly by the release owner.

  prepare         read-only: capture raw/merged config and Worker risk defaults, start the
                  release chain with the v1 -> v2 packet (--cost-objective is required)
  prepare-change  local: append a v2 constraints change (--set key=JSON) derived from the chain end;
                  with --continue-from CHAIN --step k, start a new chain from that chain's packet k
                  (the next release after Pk is activated: its S is Pk)
  prepare-risk    risk-only link (G0b): add absent trading:risk_config fields (--risk-set
                  section.key=JSON, add-only, policy unchanged). With no chain in --out and no
                  --continue-from it starts the chain at the live step (read-only KV/Worker reads);
                  otherwise it appends to the chain end / continues like prepare-change
  prepare-risk-nested-add  nested add-missing risk link (board#750 B1): add absent dotted
                  trading:risk_config fields (depth >= 2, e.g. portfolio.storedRiskV2.memberRules;
                  --risk-nested-set SECTION.PATH=JSON and/or --risk-nested-file JSON_MAP). Every
                  parent must exist as a dict and existing keys are never overwritten. Starts /
                  appends / continues like prepare-risk
  prepare-risk-retired-remove  retired-field removal risk link (board#750 B1): delete explicitly
                  retired trading:risk_config leaves (--risk-remove SECTION.PATH, e.g.
                  portfolio.storedRiskV2.foreignNet5dTrigger); refuses live KV-owned fields.
                  Starts / appends / continues like prepare-risk
  prepare-risk-value  risk value-change link (board#669 / #229): update existing whitelisted
                  trading:risk_config fields (--risk-change section.key=FROM:TO, policy and
                  trading:config unchanged). Starts at the live step / appends / continues like
                  prepare-risk
  prepare-opb     link that replaces the v2 relative-arms OPB block (or a v3 block, e.g. to add
                  D1b arm_reference_exposure_cap) with the v3 block read from
                  --opb-file (every v3 knob written out in the file; nothing defaulted here; the
                  policy identity is recomputed). Starts at the live step / appends / continues
                  like prepare-risk
  prepare-fees    fees link: add absent trading:config.fees fields (--fees-set KEY=JSON, add-only,
                  policy and risk_config unchanged), e.g. commissionDiscountFactor=0.25 (Wei 12/2: L4
                  decides on the commission net of the month-end rebate). Starts at the live step /
                  appends / continues like prepare-risk
  prepare-position  position link: add absent trading:config.position fields (--position-set KEY=JSON,
                  add-only, policy and risk_config unchanged), e.g. l4SecondWaitingDeadlineFill=true
                  (board#644), l4UnfillableFeedback={...} (board#802), or executionQuoteMaxAgeMs={...}
                  (board#816). Starts at the live step / appends / continues like prepare-risk
  prepare-swing-entry  swing-entry link (board#249 Part B/C): add absent trading:config.position.swingEntry
                  fields (--swing-entry-set KEY=JSON, add-only, policy and risk_config unchanged). Starts at
                  the live step / appends / continues like prepare-fees
  prepare-swing-entry-value  swing-entry value-change link (board#249 Part B/C): update existing
                  trading:config.position.swingEntry fields (--swing-entry-change KEY=FROM_JSON:TO_JSON,
                  strict FROM match, policy and risk_config unchanged)
  prepare-allocation  link that removes the alphaFramework.allocation copies of the allocator knobs
                  policy v2 owns (alphaStrength, riskAversion, turnoverPenalty, l2Penalty and their
                  snake_case aliases; NEW-H1f). Only trading:config is written; the Worker must no
                  longer default these keys first. Starts / appends / continues like prepare-opb
  prepare-circuit-scales  link that removes retired circuit.positionScales.lossStreak once
                  circuit.lossGuard.scale is the sole P5 owner (values must match). Only
                  trading:config is written; the Worker must accept 3-key positionScales first.
                  Starts / appends / continues like prepare-allocation
  prepare-drawdown-halt   link that moves trading:config.circuit.drawdownHalt into
                  trading:risk_config.portfolio.drawdownHalt (risk_config written first, then
                  trading:config; rollback reverses). Policy unchanged. Starts / appends /
                  continues like prepare-circuit-scales
  prepare-intraday-dead-fields  link that removes the four retired trading:config.intraday fields
                  (rescoreExitThreshold, rescoreWarnThreshold, rescoreDecaySensitivity,
                  maxRescoreExitsPerDay) left unread after board#821 (board#903). Only
                  trading:config is written; policy and risk_config stay unchanged. Starts /
                  appends / continues like prepare-circuit-dead-fields
  prepare-covariance-estimator  link (board#1031 + SA #2) that sets (--covariance-estimator
                  pairwise_fallback_v1 | constant_correlation_lw_v1) OR removes
                  (--remove-covariance-estimator) ONLY l4Distribution.sealedExecution.covariance_estimator
                  and recomputes approved_policy_identity. Same-chain rollback restores the prior policy;
                  post-model-cutover rollback MUST use --remove-covariance-estimator so the resulting
                  policy identity equals the pre-enable policy identity (NEVER rewrite to
                  pairwise_fallback_v1). Refuses if live Worker does not yet recognize the field;
                  setting constant_correlation_lw_v1 ALSO refuses unless live ml-controller carries
                  L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True in ml-controller/services/l4_portfolio.py
                  (PR #1016 / Card #1037). Prints the manifest fields to update (never raw values).
  prepare-delisting-auto-sell   link (board#1032) that toggles ONLY
                  trading:config.delistingAutoSell.enabled (true | false); policy and risk_config
                  stay unchanged. Refuses if live Worker does not yet recognize delistingAutoSell.
                  Prints the manifest fields to update (never raw values).
  grant           local: derive P1..Pn from the release's S grant and validate every grant
  activate        dry-run unless --execute: move one adjacent step to --to (source|1..n);
                  forward follows the packet write order, backward its rollback order
  activate-chain  dry-run unless --execute (SA #1): pre-flight simulate EVERY step from the live
                  state to --to (REQUIRED with --execute; dry-run defaults to end of chain) before
                  writing anything; if any step fails mid-chain, automatically roll back all written
                  steps in reverse order with full readback. Rollback restores every KV value first
                  (retrying transient read/write errors up to 3 times; snapshot/receipt write errors
                  are logged as warnings without aborting rollback; any single-key failure continues
                  rolling back remaining keys and prints exact rolled_back / not_rolled_back /
                  stopped_at before exiting non-zero) and verifies afterwards; it never overwrites
                  a value another writer put there meanwhile (rollback_failed: resolve by hand). A
                  killed process rolls nothing back: re-run with --to source (or if already at target
                  without post-write verification, run `activate --to <step> --execute` to verify).

Operational Runbook & Fixed Ordering (SA 12/28 + 12/29):
  - Always pass --authorization "<verbatim Wei authorization>" to grant / activate / activate-chain.
  - Run `git fetch` first so the local repo contains BOTH the live Worker's provenance sourceSha
    AND the live ml-controller's STOCKVISION_SOURCE_SHA, and avoid overlapping config writers during
    execution (KV reads have ~1 min cache, so pre-write re-read cannot catch a concurrent write
    still hidden behind cache).
  - 1/11 Cutover Fixed Order (SA #1): monthly model cutover (tools/r33_cutover_switch.py) is a
    separate tool and MUST NOT be merged into this chain. On 1/11, the order is strictly fixed:
      0. Precondition (REQUIRED before enabling P2 / R1): live ml-controller MUST already be
         deployed with the certified R1 solve-time fix (PR #1016 / Card #1037:
         L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True in ml-controller/services/l4_portfolio.py),
         and live Worker MUST carry PR #1003 (and PR #996 if staging P3), all readback-verified.
         Without the controller R1 marker, prepare-covariance-estimator / activate / activate-chain
         refuse constant_correlation_lw_v1 with 0 writes.
      1. Run monthly model cutover (tools/r33_cutover_switch.py) and verify full readback first.
      2. Then build & stage the policy switch chain from the post-cutover live state:
         P1: prepare-opb ...
         P2: prepare-covariance-estimator --covariance-estimator constant_correlation_lw_v1 ...
         P3: prepare-delisting-auto-sell --delisting-auto-sell false ...   (SA #3: staged in the
             post-1/11 chain so it is ready before the 1/15 live trial; DO NOT place before 1/11)
      3. Deploy a new release carrying this prepared policy chain (with its admission receipt and
         S grant) before running grant / activation.
      4. Run grant, then activate-chain --authorization "<Wei>" --to 2 --execute (--to is REQUIRED
         with --execute; atomically activates P1 -> P2 while leaving P3 staged for immediate
         emergency disable on 1/15). If killed after writing P2 before verification completes,
         `activate-chain --to 2` returns already_at_target without re-verifying: run
         `activate --to 2 --execute` to perform full post-write verification.
  - Post-Model-Cutover Rollback of covariance_estimator (SA #2): start a fresh chain from live with
    `prepare-covariance-estimator --remove-covariance-estimator` (removes the field so
    approved_policy_identity equals the pre-enable identity; NEVER rewrite to pairwise_fallback_v1;
    exempt from the R1 solver-fix gate).
  - Live Worker & Controller Guardrails (SA #4 + 12/29 R1 Gate): run `git fetch` before running;
    prepare-covariance-estimator (set), prepare-delisting-auto-sell, activate, and activate-chain
    verify live Worker /api/health provenance sourceSha's worker/src/lib/tradingConfig.ts recognizes
    each newly written switch field, and enabling constant_correlation_lw_v1 verifies live
    ml-controller's ml-controller/services/l4_portfolio.py defines
    L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True. Rollbacks and field removal are exempt.

grant and activate validate grants against the release's native Paper bundle: --admission-dir
(the new-grant admission output of tools/release/release.py) sets NATIVE_PAPER_RUNNER to its
native-paper.cjs after checking it against the admission receipt (CD-NEW-07; if a caller has
already set NATIVE_PAPER_RUNNER to a different path, it fails closed). The admission must also
be the one this run works on, checked from local files before any credential or cloud read:
the controller's release manifests are the ones the admission wrote (runtime_admission == the
receipt's new_key), --out's policy-chain.json is the chain it admitted, and --source-grant (grant)
or every local P grant (activate) comes from its S grant. Another release's admission stops there.

Ports audits/risk-review-20261014/activate_policy.py. Optimistic rechecks
before every write and readback after it; KV has no CAS. Never rewrites a
sealed plan, dispatches a job, stages or deletes a grant, or enables Live.
"""
from __future__ import annotations

import argparse
import ast
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from urllib.parse import quote

REPO = Path(__file__).resolve().parents[1]
REGION = 'asia-east1'
SNAPSHOT_HASH_JS = r'''
const crypto=require('node:crypto');
const canonical=v=>v===null||typeof v!=='object'?JSON.stringify(v):Array.isArray(v)?'['+v.map(canonical).join(',')+']'
  :'{'+Object.keys(v).sort().map(k=>JSON.stringify(k)+':'+canonical(v[k])).join(',')+'}';
for (const value of JSON.parse(require('node:fs').readFileSync(0,'utf8')))
  console.log(crypto.createHash('sha256').update(canonical(value)).digest('hex').slice(0,8));
'''


def chain_label(start, target):
    return ('source' if start == 0 else 'P' + str(start)) + '->' + ('source' if target == 0 else 'P' + str(target))


def refuse_incomplete_risk_writes(pending, context):
    """board#736: a trading:risk_config value missing a KV-owned field is never written, forward or rollback
    (every packet kind of l4_release_packet / l4_policy_activation reaches KV only through this step)."""
    if str(REPO / 'tools') not in sys.path:
        sys.path.insert(0, str(REPO / 'tools'))
    from risk_config_owned_fields import require_complete_risk_config
    for key, _, to in pending:
        if key == 'trading:risk_config':
            require_complete_risk_config(to, context)


def load(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def save(out, name, value):
    (out / name).write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n', encoding='utf-8', newline='\n')


def use_admission_bundle(admission: Path) -> Path:
    """Point NATIVE_PAPER_RUNNER at the admission's native bundle, proven by its receipt checksum."""
    receipt = load(admission / 'admission-receipt.json')
    bundle = (admission / 'native-paper.cjs').resolve()
    if receipt.get('mode') != 'new-grant' or not receipt.get('native_bundle_sha256'):
        raise SystemExit('--admission-dir must be a new-grant admission with a native bundle')
    if not bundle.is_file() or hashlib.sha256(bundle.read_bytes()).hexdigest() != receipt['native_bundle_sha256']:
        raise RuntimeError('admission_native_bundle_checksum_mismatch')
    existing = os.environ.get('NATIVE_PAPER_RUNNER', '').strip()
    if existing and Path(existing).resolve() != bundle:
        raise RuntimeError('native_paper_runner_differs_from_admission')
    os.environ['NATIVE_PAPER_RUNNER'] = str(bundle)
    return bundle


# policy_grants() changes only these fields of the S grant (and configuration's two KV values)
POLICY_GRANT_FIELDS = ('configuration', 'approved_l4_execution_policy_change', 'approval_checksum')
POLICY_CONFIG_FIELDS = ('trading_config', 'risk_config')
ADMITTED_MANIFESTS = ('native_execution_behavior_release.json', 'strategy_nav_source_release.json')


def bind_admission(admission: Path, command: str, *, source_grant: Path | None, controller: Path, out: Path,
                   authorization: str | None = None):
    """Fail closed unless --admission-dir belongs to the grants this run validates or activates.

    Local files only: it runs before load_environment(), so a wrong directory never reaches a
    credential, KV or Cloud Run read. Both commands: the controller's release manifests are the
    bytes the admission wrote (runtime_admission == the receipt's new_key) and --out's policy chain
    is the one it admitted. grant: --source-grant is the admission's S grant. activate: every local
    P grant is derived from that S grant. When --authorization is supplied (or when the manifest
    declares an authorization string), verbatim consistency is enforced before any cloud read.
    """
    sha = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
    receipt = load(admission / 'admission-receipt.json')
    s_path = admission / 'source-grant.json'
    s_grant = load(s_path) if s_path.is_file() else None
    if not receipt.get('new_key') or s_grant is None or s_grant.get('approval_checksum') != receipt.get('approval_checksum'):
        raise RuntimeError('admission_source_grant_not_bound_to_receipt')
    behavior = load(controller / 'services' / ADMITTED_MANIFESTS[0])
    recorded = receipt.get('manifest_sha256') or {}
    if behavior.get('runtime_admission') != receipt['new_key'] or any(
            sha(controller / 'services' / name) != recorded.get(name) for name in ADMITTED_MANIFESTS):
        raise RuntimeError('admission_not_for_this_release:' + str(behavior.get('runtime_admission')))
    if 'authorization' in behavior:
        manifest_auth = behavior.get('authorization')
        if not isinstance(manifest_auth, str) or not manifest_auth.strip():
            raise RuntimeError('admission_authorization_missing')
        if s_grant.get('source_reference') is not None and s_grant.get('source_reference') != manifest_auth:
            raise RuntimeError('admission_authorization_mismatch')
    if authorization is not None:
        manifest_auth = behavior.get('authorization')
        if not isinstance(manifest_auth, str) or not manifest_auth.strip():
            raise RuntimeError('activation_authorization_missing')
        if authorization != manifest_auth:
            raise RuntimeError('activation_authorization_mismatch')
    chain_sha = receipt.get('policy_chain_sha256')
    if chain_sha is None:
        raise RuntimeError('admission_has_no_policy_chain')
    chain_path = out / 'policy-chain.json'
    if not chain_sha or not chain_path.is_file() or sha(chain_path) != chain_sha:
        raise RuntimeError('admission_not_for_this_policy_chain')
    if command == 'grant':
        if source_grant is None:
            raise SystemExit('grant needs --source-grant')
        if load(source_grant).get('approval_checksum') != receipt['approval_checksum']:
            raise RuntimeError('admission_not_for_source_grant')
        return receipt
    grants_path = out / 'policy-grants.json'
    if not grants_path.is_file():
        raise SystemExit('activate needs ' + str(grants_path) + ' (run grant first)')

    def shared(grant):
        rest = {k: v for k, v in grant.items() if k not in POLICY_GRANT_FIELDS}
        rest['configuration'] = {k: v for k, v in grant.get('configuration', {}).items() if k not in POLICY_CONFIG_FIELDS}
        return rest
    for index, grant in enumerate(load(grants_path), 1):
        if shared(grant) != shared(s_grant):
            raise RuntimeError('policy_grant_not_derived_from_admission:P' + str(index))
    return receipt


def load_explicit_json(path):
    """A reviewed JSON file: a repeated key or a NaN/Infinity literal is an error, not last-wins."""
    def pairs(items):
        keys = [key for key, _ in items]
        if len(keys) != len(set(keys)):
            raise SystemExit('duplicate key in ' + str(path))
        return dict(items)

    def constant(name):
        raise SystemExit('non-finite number ' + name + ' in ' + str(path))
    return json.loads(Path(path).read_text(encoding='utf-8'), object_pairs_hook=pairs, parse_constant=constant)


def load_explicit_json_text(text, *, flag='--fees-set'):
    """One numeric CLI value: finite numbers only (NaN/Infinity is an error, not a float)."""
    def constant(name):
        raise SystemExit('non-finite number ' + name + ' in ' + flag)
    return json.loads(text, parse_constant=constant)


def parse_risk_change_arg(item):
    """Parse one `--risk-change SECTION.KEY=FROM:TO` item into `(path, {'from': frm, 'to': to})`."""
    path, eq, pair = item.partition('=')
    if not eq or not path:
        raise SystemExit('--risk-change needs distinct SECTION.KEY=FROM:TO items')
    frm_raw, colon, to_raw = pair.partition(':')
    if not colon or not frm_raw or not to_raw or ':' in to_raw:
        raise SystemExit('--risk-change needs distinct SECTION.KEY=FROM:TO items')
    try:
        frm = load_explicit_json_text(frm_raw, flag='--risk-change')
        to = load_explicit_json_text(to_raw, flag='--risk-change')
    except json.JSONDecodeError as exc:
        raise SystemExit('invalid number in --risk-change: ' + str(exc)) from exc
    if type(frm) not in (int, float) or type(to) not in (int, float):
        raise SystemExit('--risk-change FROM and TO must be finite numbers')
    return path, {'from': frm, 'to': to}


def parse_swing_entry_change_arg(item):
    """Parse `--swing-entry-change KEY=FROM_JSON:TO_JSON` (handles JSON strings containing colons like \"10:30\")."""
    key, eq, pair = item.partition('=')
    if not eq or not key or not pair:
        raise SystemExit('--swing-entry-change needs distinct KEY=FROM_JSON:TO_JSON items')

    def constant(name):
        raise SystemExit('non-finite number ' + name + ' in --swing-entry-change')

    decoder = json.JSONDecoder(parse_constant=constant)
    try:
        frm, idx = decoder.raw_decode(pair, 0)
    except json.JSONDecodeError as exc:
        raise SystemExit('invalid FROM JSON in --swing-entry-change: ' + str(exc)) from exc
    if idx >= len(pair) or pair[idx] != ':':
        raise SystemExit('--swing-entry-change needs distinct KEY=FROM_JSON:TO_JSON items')
    try:
        to, end_idx = decoder.raw_decode(pair, idx + 1)
    except json.JSONDecodeError as exc:
        raise SystemExit('invalid TO JSON in --swing-entry-change: ' + str(exc)) from exc
    if end_idx != len(pair):
        raise SystemExit('--swing-entry-change trailing characters after TO JSON')
    return key, {'from': frm, 'to': to}


# Card #957 (P4 paper Phase 1 Batch 1): PG-native SQL constants (not wired into live flow).
PG_ACTIVATE_L4_SEALED_PLAN_IDS_SQL = (
    "SELECT plan_id FROM paper.l4_portfolio_plans_v1 WHERE account_id = 1 ORDER BY plan_id ASC"
)
PG_ACTIVATE_L4_SEALED_PLAN_PAYLOAD_SQL = (
    "SELECT plan_id, payload_json FROM paper.l4_portfolio_plans_v1 "
    "WHERE account_id = 1 AND plan_id = $1"
)


def sealed_plans(paper):
    # One plan per request: all payloads together (~128 MB on 2026-11-02) exceed a D1 response.
    ids = paper.query('SELECT plan_id FROM l4_portfolio_plans_v1 WHERE account_id=1 ORDER BY plan_id')
    return [paper.query('SELECT plan_id,payload_json FROM l4_portfolio_plans_v1 WHERE account_id=1 AND plan_id=?',
                        [row['plan_id']])[0] for row in ids]


def _has_nested_path(obj, path):
    current = obj
    for segment in path.split('.'):
        if not isinstance(current, dict) or segment not in current:
            return False
        current = current[segment]
    return True


def _get_nested_path(obj, path):
    current = obj
    for segment in path.split('.'):
        current = current[segment]
    return current


def _pop_nested_path(obj, path):
    parts = path.split('.')
    current = obj
    for segment in parts[:-1]:
        if not isinstance(current, dict) or segment not in current:
            return False, None
        current = current[segment]
    if not isinstance(current, dict) or parts[-1] not in current:
        return False, None
    return True, current.pop(parts[-1])


def effective_risk_change_allowed(before, after, declared, *, forward, free=(), removed=()):
    """Worker effective risk config before/after one step; only `declared` ('section.path...'),
    `free`, and `removed` paths may move. Forward: `declared` paths must show the declared values
    and `removed` paths must be absent. Backward: declared/removed paths are not compared (raw KV
    rollback is verified by step_writes and KV readback; every sibling/untouched field must match)."""
    def split(view):
        rest = json.loads(json.dumps(view))
        moved = {}
        for path in (*declared, *free, *removed):
            present, value = _pop_nested_path(rest, path)
            if present:
                moved[path] = value
        return rest, moved
    rest_before, _ = split(before)
    rest_after, moved_after = split(after)
    if rest_before != rest_after:
        return False
    if not forward:
        return True
    if any(path not in moved_after or moved_after[path] != value for path, value in declared.items()):
        return False
    return all(path not in moved_after for path in removed)


def risk_view_expectation(chain, start, target):
    """(declared, free, forward) for the Worker effective risk view after one step to `target`.

    A resumed step whose writes all landed (start == target) cannot tell its direction from KV,
    and `before` was read after the write (the edge cache may show either side): the fields both
    adjacent packets declare may differ from `before`; those the target raw risk_config carries
    must show their target values (forward: the target packet's declared values)."""
    from services.l4_policy_activation import chain_states, declared_removed_risk_fields, declared_risk_fields
    if start != target:
        return declared_risk_fields(chain[max(start, target) - 1]['activation']), (), target > start
    raw = chain_states(chain)[target]['trading:risk_config']
    touched = {}
    removed_touched = []
    for index in (target - 1, target):
        if 0 <= index < len(chain):
            activation = chain[index]['activation']
            touched.update(declared_risk_fields(activation))
            for path in declared_removed_risk_fields(activation):
                if path not in removed_touched:
                    removed_touched.append(path)
    declared, free = {}, []
    for path in touched:
        if _has_nested_path(raw, path):
            declared[path] = _get_nested_path(raw, path)
        else:
            free.append(path)
    for path in removed_touched:
        if _has_nested_path(raw, path):
            declared[path] = _get_nested_path(raw, path)
    return declared, tuple(free), True


def risk_view_removed_expectation(chain, start, target):
    """Dotted paths that must be absent in the Worker effective view after step start -> target."""
    from services.l4_policy_activation import chain_states, declared_removed_risk_fields
    if start != target:
        return declared_removed_risk_fields(chain[max(start, target) - 1]['activation'])
    raw = chain_states(chain)[target]['trading:risk_config']
    removed = []
    for index in (target - 1, target):
        if 0 <= index < len(chain):
            for path in declared_removed_risk_fields(chain[index]['activation']):
                if not _has_nested_path(raw, path) and path not in removed:
                    removed.append(path)
    return tuple(removed)


# The Worker reads trading:risk_config through the KV edge cache (~60 s), so its effective view
# lags a write by up to about a minute. Each read is itself bounded so a hung request cannot
# outlast the poll.
WORKER_RISK_VIEW_TIMEOUT_S = 120.0
WORKER_RISK_VIEW_INTERVAL_S = 5.0
WORKER_RISK_VIEW_REQUEST_TIMEOUT_S = 15.0


KV_READBACK_WINDOW_SECONDS = 90
KV_READBACK_INTERVAL_SECONDS = 5
# Cloudflare KV REST reads are edge-cached for ~60s and PUT does not purge the edge cache.
# Wait >60s before re-reading during rollback or final rollback confirmation so a stale
# pre-PUT cached read can never masquerade as "already restored" or hide a foreign write.
KV_EDGE_CACHE_SETTLE_SECONDS = 65.0


def kv_readback_eventually(get, name, value, *, window=KV_READBACK_WINDOW_SECONDS,
                           interval=KV_READBACK_INTERVAL_SECONDS, clock=time.monotonic, sleep=time.sleep):
    """True once get(name) returns exactly `value`. The KV REST read is edge-cached for about a
    minute after the last read, so a write that follows a read of the same key (the snapshot index,
    trading:config) reads back the old value at first; read again until `window` has passed."""
    deadline = clock() + window
    while True:
        if get(name) == {'http_status': 200, 'body': value}:
            return True
        if clock() >= deadline:
            return False
        sleep(interval)


def worker_risk_view_reader(call, *, require_no_repair=False):
    """fetch(timeout) for the Worker effective risk view; `call(timeout)` returns the reply of
    GET /api/admin/risk-config. Only an HTTP 200 view the Worker built from KV (source 'kv') counts:
    a non-200, a missing key or a KV read error (the Worker answers 200 with its FAIL_CLOSED view,
    source 'missing' / 'error') is None, i.e. not available. When `require_no_repair=True`, a view
    whose response reports `needsRepair: True` is also rejected (retry / fail closed)."""
    def fetch(timeout):
        reply = call(timeout)
        body = reply.get('body')
        if (reply.get('http_status') != 200 or not isinstance(body, dict) or body.get('source') != 'kv'
                or not isinstance(body.get('effective'), dict)):
            return None
        if require_no_repair and body.get('needsRepair') is True:
            return None
        return body['effective']
    return fetch


def _transport_errors():
    try:
        import httpx
    except ImportError:
        return ()
    return (httpx.TransportError,)   # timeouts, connect errors, a dropped connection


def _poll_worker_risk_view(fetch, accept, *, timeout=None, interval=None, transient=None):
    """Call fetch(request_timeout) until accept(view); bounded by `timeout` (fail closed).

    A transport error or an unavailable view (None) is retried within the same bound."""
    timeout = WORKER_RISK_VIEW_TIMEOUT_S if timeout is None else timeout
    interval = WORKER_RISK_VIEW_INTERVAL_S if interval is None else interval
    transient = _transport_errors() if transient is None else transient
    deadline = time.monotonic() + timeout
    while True:
        try:
            view = fetch(max(1.0, min(WORKER_RISK_VIEW_REQUEST_TIMEOUT_S, deadline - time.monotonic())))
        except transient:
            view = None
        if view is not None and accept(view):
            return view
        if time.monotonic() >= deadline:
            raise RuntimeError('worker_effective_risk_config_changed' if view is not None
                               else 'worker_risk_config_unavailable')
        time.sleep(interval)


def read_worker_risk_view(fetch, **poll):
    """The Worker effective risk view before a step; fails closed if no KV-backed view arrives."""
    return _poll_worker_risk_view(fetch, lambda view: True, **poll)


def wait_for_worker_risk_view(fetch, before, declared, *, forward, free=(), removed=(), **poll):
    """Poll the Worker effective risk view until the step's change is visible; bounded.

    A view that moved outside the declared fields keeps polling (a stale edge copy) until the
    deadline, then fails."""
    return _poll_worker_risk_view(
        fetch, lambda view: effective_risk_change_allowed(before, view, declared, forward=forward, free=free, removed=removed), **poll)


def verify_worker_risk_step(fetch, before, chain, start, target, **poll):
    """After the writes of one step start -> target: the Worker view shows exactly that step."""
    declared, free, forward = risk_view_expectation(chain, start, target)
    removed = risk_view_removed_expectation(chain, start, target)
    return wait_for_worker_risk_view(fetch, before, declared, forward=forward, free=free, removed=removed, **poll)


def verify_risk_step_readbacks(chain, start, target, *, raw_after, worker_after):
    """Explicit raw-KV + Worker-view readback verification for nested-add and retired-remove links (board#750 B1)."""
    from services.l4_policy_activation import (
        RISK_NESTED_ADD_SCHEMA,
        RISK_RETIRED_REMOVE_SCHEMA,
        verify_risk_nested_add_readback,
        verify_risk_retired_remove_readback,
    )
    if target <= 0 or start > target:
        return
    packet = chain[target - 1]
    activation = packet['activation']
    schema = activation.get('schema_version')
    if schema == RISK_NESTED_ADD_SCHEMA:
        added = activation['risk_config_added_fields']
        verify_risk_nested_add_readback(packet['rollback_risk_config'], packet['next_risk_config'], raw_after, added)
        for path, expected_value in added.items():
            if not _has_nested_path(worker_after, path) or _get_nested_path(worker_after, path) != expected_value:
                raise RuntimeError('worker_nested_add_readback_mismatch:' + path)
    elif schema == RISK_RETIRED_REMOVE_SCHEMA:
        removed = activation['removed_risk_paths']
        verify_risk_retired_remove_readback(packet['rollback_risk_config'], packet['next_risk_config'], raw_after, removed)
        for path in removed:
            if _has_nested_path(worker_after, path):
                raise RuntimeError('worker_retired_remove_readback_still_present:' + path)


STEP_WRITTEN = ('trading_config', 'risk_config')


def pinned_before_write(expected, current=None, *, include_adaptive=False):
    """Fail before any KV write unless the live configuration already equals `expected` outside the
    fields this step writes."""
    from services.active8_paper_admission import runtime_configuration_identity
    from services.paired_nav_journal import digest
    if current is None:
        from services.active8_nav_adoption import current_execution_configuration
        current = current_execution_configuration()
    def _project(config):
        projected = {k: v for k, v in runtime_configuration_identity(config).items() if k not in STEP_WRITTEN}
        if include_adaptive:
            frozen = (projected.get('native_execution_policy') or {}).get('frozen_kv')
            if isinstance(frozen, dict):
                frozen.pop('ml:adaptive_params', None)
        return projected
    live, pinned = _project(current), _project(expected)
    if digest(live) != digest(pinned):
        raise RuntimeError('runtime_configuration_not_pinned_before_write')


LINK_COMMANDS = ('prepare-change', 'prepare-risk', 'prepare-risk-nested-add', 'prepare-risk-retired-remove',
                 'prepare-risk-value', 'prepare-opb', 'prepare-fees',
                 'prepare-position', 'prepare-swing-entry', 'prepare-swing-entry-value',
                 'prepare-allocation', 'prepare-circuit-scales', 'prepare-circuit-dead-fields',
                 'prepare-intraday-dead-fields',
                 'prepare-adaptive-meta', 'prepare-drawdown-halt',
                 'prepare-covariance-estimator', 'prepare-delisting-auto-sell')


def manifest_update_notice(changed_config_path: str) -> dict:
    """Metadata-only notice of config/kv/manifest.json fields to update; never includes raw KV values."""
    return {
        'file': 'config/kv/manifest.json',
        'kv_key': 'trading:config',
        'update_fields': ['keys.trading:config.digest'],
        'changed_config_path': changed_config_path,
        'digest_command': 'cd worker && npx tsx scripts/kvConfigDigest.ts trading:config <raw-value-file> <digest-key-file>',
    }


WORKER_HEALTH_TIMEOUT_S = 15.0
_GIT_SHA_RE = re.compile(r'^[0-9a-f]{40}$')
GUARDED_WORKER_FIELDS = (
    'l4Distribution.sealedExecution.covariance_estimator',
    'delistingAutoSell.enabled',
)
R1_COVARIANCE_ESTIMATOR = 'constant_correlation_lw_v1'
R1_SOLVER_FIX_MARKER = 'L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1'
R1_SOLVER_FIX_CONTROLLER_FILE = 'ml-controller/services/l4_portfolio.py'
ROLLBACK_IO_RETRIES = 3
ROLLBACK_IO_RETRY_DELAY_S = 1.0


def _trading_config_covariance_estimator(trading_config):
    if not isinstance(trading_config, dict):
        return None
    sealed = (trading_config.get('l4Distribution') or {}).get('sealedExecution')
    return sealed.get('covariance_estimator') if isinstance(sealed, dict) else None


def required_worker_fields_for_trading_config(trading_config) -> tuple[str, ...]:
    """Switch fields present in a target trading:config that the live Worker validator/merger must recognize."""
    if not isinstance(trading_config, dict):
        return ()
    fields = []
    sealed = (trading_config.get('l4Distribution') or {}).get('sealedExecution')
    if isinstance(sealed, dict) and 'covariance_estimator' in sealed:
        fields.append('l4Distribution.sealedExecution.covariance_estimator')
    if 'delistingAutoSell' in trading_config:
        fields.append('delistingAutoSell.enabled')
    return tuple(fields)


def required_worker_fields_for_transition(frm, to_val, *, forward: bool) -> tuple[str, ...]:
    """Worker fields to verify for one trading:config transition.

    Forward writes verify every guarded switch field present in `to_val`. Backward rollbacks
    exempt guarded fields that are already present in `frm` so an operator can always roll back
    (e.g. P3 -> P2 -> source) even if live Worker was reverted or /api/health is unreachable.
    """
    target_fields = required_worker_fields_for_trading_config(to_val)
    if forward:
        return target_fields
    existing_fields = set(required_worker_fields_for_trading_config(frm))
    return tuple(field for field in target_fields if field not in existing_fields)


def transition_enables_r1(frm, to_val, *, forward: bool = True) -> bool:
    """True iff a trading:config transition (forward OR backward) turns constant_correlation_lw_v1 ON.
    Emergency rollbacks OFF R1 (to_val != R1) remain exempt so operators can always disable R1."""
    del forward
    return (
        _trading_config_covariance_estimator(to_val) == R1_COVARIANCE_ESTIMATOR
        and _trading_config_covariance_estimator(frm) != R1_COVARIANCE_ESTIMATOR
    )


def _target_names(node: ast.AST) -> list[str]:
    if isinstance(node, ast.Name):
        return [node.id]
    if isinstance(node, (ast.Tuple, ast.List)):
        out: list[str] = []
        for elt in node.elts:
            out.extend(_target_names(elt))
        return out
    if isinstance(node, ast.Starred):
        return _target_names(node.value)
    return []


def controller_portfolio_has_r1_solver_fix(py_text: str) -> bool:
    """True iff `ml-controller/services/l4_portfolio.py` declares top-level
    `L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True` (exact Python bool `True`, via AST)
    with ZERO re-assignments, deletions, augmented assignments, multi-target assignments,
    or nested modifications anywhere in the file."""
    try:
        tree = ast.parse(py_text)
    except SyntaxError:
        return False
    marker_events = 0
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            for target in node.targets:
                marker_events += _target_names(target).count(R1_SOLVER_FIX_MARKER)
        elif isinstance(node, ast.AnnAssign):
            marker_events += _target_names(node.target).count(R1_SOLVER_FIX_MARKER)
        elif isinstance(node, ast.AugAssign):
            marker_events += _target_names(node.target).count(R1_SOLVER_FIX_MARKER)
        elif isinstance(node, ast.Delete):
            for target in node.targets:
                marker_events += _target_names(target).count(R1_SOLVER_FIX_MARKER)
        elif isinstance(node, ast.NamedExpr):
            marker_events += _target_names(node.target).count(R1_SOLVER_FIX_MARKER)
        elif isinstance(node, (ast.For, ast.AsyncFor)):
            marker_events += _target_names(node.target).count(R1_SOLVER_FIX_MARKER)
        elif isinstance(node, (ast.With, ast.AsyncWith)):
            for item in node.items:
                if item.optional_vars is not None:
                    marker_events += _target_names(item.optional_vars).count(R1_SOLVER_FIX_MARKER)
        elif isinstance(node, ast.ExceptHandler):
            if node.name == R1_SOLVER_FIX_MARKER:
                marker_events += 1
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                bound = alias.asname or alias.name.split('.')[0]
                if bound == R1_SOLVER_FIX_MARKER:
                    marker_events += 1
    if marker_events != 1:
        return False
    for node in tree.body:
        if isinstance(node, ast.Assign):
            if (len(node.targets) == 1
                    and isinstance(node.targets[0], ast.Name)
                    and node.targets[0].id == R1_SOLVER_FIX_MARKER):
                return isinstance(node.value, ast.Constant) and node.value.value is True
        elif isinstance(node, ast.AnnAssign):
            if isinstance(node.target, ast.Name) and node.target.id == R1_SOLVER_FIX_MARKER:
                return isinstance(node.value, ast.Constant) and node.value.value is True
    return False


def read_controller_portfolio_at_sha(source_sha: str, *, repo: Path = REPO) -> str:
    """Read ml-controller/services/l4_portfolio.py at the exact commit the live controller serves."""
    if not isinstance(source_sha, str) or not _GIT_SHA_RE.match(source_sha):
        raise RuntimeError('live_controller_provenance_unavailable')
    proc = subprocess.run(
        ['git', '-C', str(repo), 'show', f'{source_sha}:{R1_SOLVER_FIX_CONTROLLER_FILE}'],
        capture_output=True, text=True, timeout=30,
    )
    if proc.returncode != 0 or not proc.stdout:
        raise RuntimeError('live_controller_portfolio_source_unavailable:' + source_sha)
    return proc.stdout


def require_live_controller_r1_solver_fix(
    controller_sha: str | None,
    *,
    repo: Path = REPO,
    release: dict | None = None,
) -> dict:
    """CR r3 SA #1 gate: refuse enabling constant_correlation_lw_v1 unless the live controller
    carries the certified R1 solve-time fix marker (PR #1016 / Card #1037) and (when Cloud Run
    traffic info is present) latest_ready_revision serves 100% of live traffic."""
    if not isinstance(controller_sha, str) or not _GIT_SHA_RE.match(controller_sha):
        raise RuntimeError('live_controller_provenance_unavailable')
    if isinstance(release, dict) and ('traffic' in release or 'latest_ready_revision' in release):
        latest_rev = release.get('latest_ready_revision')
        traffic = release.get('traffic')
        if not isinstance(latest_rev, str) or not latest_rev.strip() or not isinstance(traffic, list):
            raise RuntimeError('live_controller_latest_revision_not_serving_100pct')
        total_pct = sum(int(r.get('percent') or 0) for r in traffic if isinstance(r, dict))
        latest_pct = sum(
            int(r.get('percent') or 0)
            for r in traffic
            if isinstance(r, dict) and (r.get('revisionName') == latest_rev or r.get('latestRevision') is True)
        )
        if total_pct != 100 or latest_pct != 100:
            raise RuntimeError(
                f'live_controller_latest_revision_not_serving_100pct:latest={latest_rev}:latest_pct={latest_pct}:total_pct={total_pct}'
            )
    py_text = read_controller_portfolio_at_sha(controller_sha, repo=repo)
    if not controller_portfolio_has_r1_solver_fix(py_text):
        raise RuntimeError(
            'live_controller_r1_solver_fix_missing:'
            f'marker={R1_SOLVER_FIX_MARKER}:file={R1_SOLVER_FIX_CONTROLLER_FILE}:controller_sha={controller_sha}'
        )
    return {
        'marker': R1_SOLVER_FIX_MARKER,
        'file': R1_SOLVER_FIX_CONTROLLER_FILE,
        'live_controller_sha': controller_sha,
    }


def _format_exc_reason(exc: BaseException) -> str:
    msg = str(exc).strip()
    return msg if msg else type(exc).__name__


def worker_trading_config_recognizes_field(ts_text: str, field_path: str) -> bool:
    """True iff `worker/src/lib/tradingConfig.ts` source recognizes and handles `field_path`."""
    if str(REPO / 'tools') not in sys.path:
        sys.path.insert(0, str(REPO / 'tools'))
    from check_trading_config_writers import extract_ts_leaf_paths, extract_ts_optional_trading_config_fields
    if field_path == 'l4Distribution.sealedExecution.covariance_estimator':
        _, sealed_keys = extract_ts_optional_trading_config_fields(ts_text)
        return field_path in sealed_keys
    if field_path == 'delistingAutoSell.enabled':
        leaves = extract_ts_leaf_paths(ts_text)
        has_resolver = bool(re.search(r'\bfunction\s+resolveDelistingAutoSellConfig\b', ts_text))
        wired_in_merge = bool(re.search(
            r'\bfunction\s+mergeConfig\b[\s\S]*?resolveDelistingAutoSellConfig\s*\(\s*partial\.delistingAutoSell\s*\)',
            ts_text,
        ))
        return 'delistingAutoSell.enabled' in leaves and has_resolver and wired_in_merge
    raise ValueError('unknown_worker_guard_field:' + field_path)


def fetch_live_worker_source_sha(request_fn) -> str:
    """Read live Worker /api/health provenance.sourceSha; fail closed if unavailable or malformed."""
    url = os.environ['STOCKVISION_WORKER_URL'].rstrip('/') + '/api/health'
    try:
        reply = request_fn(url, headers={'Cache-Control': 'no-cache'}, timeout=WORKER_HEALTH_TIMEOUT_S)
    except Exception as exc:
        raise RuntimeError('live_worker_provenance_unavailable:' + type(exc).__name__) from exc
    body = reply.get('body') if isinstance(reply, dict) else None
    source_sha = (body.get('provenance') or {}).get('sourceSha') if isinstance(body, dict) else None
    if (not isinstance(reply, dict) or reply.get('http_status') != 200
            or not isinstance(source_sha, str) or not _GIT_SHA_RE.match(source_sha)):
        raise RuntimeError('live_worker_provenance_unavailable')
    return source_sha


def read_worker_trading_config_at_sha(source_sha: str, *, repo: Path = REPO) -> str:
    """Read worker/src/lib/tradingConfig.ts at the exact commit the live Worker serves."""
    if not isinstance(source_sha, str) or not _GIT_SHA_RE.match(source_sha):
        raise RuntimeError('live_worker_provenance_unavailable')
    proc = subprocess.run(
        ['git', '-C', str(repo), 'show', f'{source_sha}:worker/src/lib/tradingConfig.ts'],
        capture_output=True, text=True, timeout=30,
    )
    if proc.returncode != 0 or not proc.stdout:
        raise RuntimeError('live_worker_trading_config_source_unavailable:' + source_sha)
    return proc.stdout


def require_live_worker_recognizes_config_fields(fields, *, request_fn, repo: Path = REPO) -> dict:
    """SA #4 guardrail: fail closed before preparing or writing any switch field the live Worker does not recognize."""
    ordered = tuple(dict.fromkeys(fields))
    if not ordered:
        return {'checked_fields': [], 'live_worker_sha': None}
    live_sha = fetch_live_worker_source_sha(request_fn)
    ts_text = read_worker_trading_config_at_sha(live_sha, repo=repo)
    unsupported = [field for field in ordered if not worker_trading_config_recognizes_field(ts_text, field)]
    if unsupported:
        raise RuntimeError(
            'live_worker_config_validator_unrecognized_field:' + ','.join(unsupported) + ':worker_sha=' + live_sha
        )
    return {'checked_fields': list(ordered), 'live_worker_sha': live_sha}


def _write_trading_config_snapshot(frm, to, *, at, source_tag, push_id, kv_get, put) -> str:
    """Write Worker-compatible trading:config snapshot + index entry before updating trading:config."""
    old_hash, new_hash = subprocess.run(
        ['node', '-e', SNAPSHOT_HASH_JS], input=json.dumps([frm, to]),
        capture_output=True, text=True, check=True,
    ).stdout.split()
    snapshot_id = 'trading:config:snapshot:' + at + ':' + new_hash
    meta = {'source': source_tag, 'push_id': push_id, 'prev_hash': old_hash, 'new_hash': new_hash}
    snapshot = {'config': to, 'meta': meta, 'pushed_at': at}
    index = kv_get('trading:config:snapshot_index')
    if index['http_status'] not in (200, 404):
        raise RuntimeError('snapshot_index_unreadable')
    entries = index['body'] if index['http_status'] == 200 else []
    put(snapshot_id, snapshot, 90 * 86400)
    put('trading:config:snapshot_index', [{'id': snapshot_id, 'pushed_at': at, 'source': meta['source'],
        'push_id': meta['push_id'], 'hash': new_hash, 'prev_hash': old_hash,
        'bytes': len(json.dumps(snapshot, ensure_ascii=False).encode('utf8'))}, *entries][:100])
    return snapshot_id


def _detect_chain_state_index(states, current, active_keys) -> int | None:
    for idx, state in enumerate(states):
        if all(current[key] == state[key] for key in active_keys):
            return idx
    return None


def _detect_stopped_state(states, active_keys, read, label, *, fallback: str) -> str:
    try:
        live = {key: read(key) for key in active_keys}
    except Exception:
        return fallback + ':kv_unreadable'
    idx = _detect_chain_state_index(states, live, active_keys)
    if idx is not None:
        return label(idx)
    matched = {}
    for key in active_keys:
        matching_states = [label(i) for i, state in enumerate(states) if live[key] == state[key]]
        matched[key] = matching_states or ['unknown']
    return fallback + ':' + json.dumps(matched, sort_keys=True)


def _run_activate_chain(*, args, out, chain, grants, source_grant, release, kv_get, read, request, risk_view, paper):
    """SA #1: pre-flight simulate EVERY step of the chain before writing; auto reverse rollback on mid-chain failure."""
    from services.active8_nav_adoption import current_execution_configuration
    from services.active8_paper_admission import runtime_configuration_identity, verify_active_approval
    from services.l4_policy_activation import chain_states, step_writes
    from services.paired_nav_journal import digest

    label = lambda i: 'source' if i == 0 else 'P' + str(i)
    states = chain_states(chain)
    active_keys = tuple(states[0].keys())
    current = {key: read(key) for key in active_keys}
    start_idx = _detect_chain_state_index(states, current, active_keys)
    if start_idx is None:
        raise ValueError('l4_policy_activation_invalid:production_config_drift_or_step_not_adjacent')
    if args.execute and args.to is None:
        raise SystemExit('activate-chain --execute needs explicit --to source|1..' + str(len(grants)))
    target_idx = len(grants) if args.to is None else (0 if args.to == 'source' else int(args.to))
    if not 0 <= target_idx <= len(grants):
        raise ValueError('l4_policy_activation_invalid:step_target')
    if target_idx == start_idx:
        summary = {'mode': 'execute' if args.execute else 'dry_run', 'status': 'already_at_target',
                   'from': label(start_idx), 'to': label(target_idx), 'cloud_writes': 0}
        print(json.dumps(summary))
        return

    step_dir = 1 if target_idx > start_idx else -1
    transitions = [(i, i + step_dir) for i in range(start_idx, target_idx, step_dir)]
    grant_for = lambda idx: (grants[idx - 1] if idx else source_grant)

    # Pre-flight simulation of EVERY step BEFORE any KV write begins.
    planned_steps = []
    required_worker_fields = []
    enables_r1 = False
    manifest_notices = []
    for s, t in transitions:
        is_forward = t > s
        sim_s, fwd_writes = step_writes(chain, states[s], t)
        if sim_s != s or not fwd_writes:
            raise RuntimeError('chain_preflight_step_invalid:' + chain_label(s, t))
        refuse_incomplete_risk_writes(fwd_writes, chain_label(s, t))
        _, rb_writes = step_writes(chain, states[t], s)
        refuse_incomplete_risk_writes(rb_writes, chain_label(t, s))
        risk_view_expectation(chain, s, t)
        pinned_before_write(grant_for(t)['configuration'], include_adaptive=('ml:adaptive_params' in active_keys))
        for key, frm, to_val in fwd_writes:
            if key == 'trading:config':
                required_worker_fields.extend(
                    required_worker_fields_for_transition(frm, to_val, forward=is_forward)
                )
                if transition_enables_r1(frm, to_val, forward=is_forward):
                    enables_r1 = True
        step_plan = {
            'from': label(s),
            'to': label(t),
            'writes': [{'key': k, 'from_checksum': digest(frm), 'to_checksum': digest(to_val)}
                       for k, frm, to_val in fwd_writes],
            'grant_checksum': grant_for(t)['approval_checksum'],
        }
        step_packet = chain[max(s, t) - 1] if max(s, t) > 0 else None
        changed_path = ((step_packet or {}).get('manifest_update_required') or {}).get('changed_config_path')
        if changed_path and any(k == 'trading:config' for k, _, _ in fwd_writes):
            notice = manifest_update_notice(changed_path)
            step_plan['manifest_update_required'] = notice
            manifest_notices.append(notice)
        planned_steps.append((s, t, fwd_writes, rb_writes, step_plan))

    worker_schema_check = require_live_worker_recognizes_config_fields(required_worker_fields, request_fn=request)
    controller_r1_solver_check = (
        require_live_controller_r1_solver_fix(release.get('source_sha'), release=release) if enables_r1 else None
    )
    sealed_before = sealed_plans(paper)
    risk_before = read_worker_risk_view(risk_view)

    plan = {
        'mode': 'execute' if args.execute else 'dry_run',
        'from': label(start_idx),
        'to': label(target_idx),
        'preflight_passed': True,
        'steps': [sp for _, _, _, _, sp in planned_steps],
        'controller_source': release['source_sha'],
        'worker_schema_check': worker_schema_check,
    }
    if controller_r1_solver_check is not None:
        plan['controller_r1_solver_check'] = controller_r1_solver_check
    if args.authorization is not None:
        plan['authorization_sha256'] = hashlib.sha256(args.authorization.encode('utf-8')).hexdigest()
    if manifest_notices:
        plan['manifest_update_required'] = manifest_notices
    stem = 'activation-chain-' + plan['from'] + '-' + plan['to']
    if not args.execute:
        save(out, stem + '-dry-run.json', plan)
        print(json.dumps(plan))
        return

    endpoint = ('https://api.cloudflare.com/client/v4/accounts/' + os.environ['CF_ACCOUNT_ID']
                + '/storage/kv/namespaces/' + os.environ['CF_KV_NAMESPACE_ID'] + '/values/')

    def put(name, value, ttl=None):
        result = request(endpoint + quote(name, safe='') + ('?expiration_ttl=' + str(ttl) if ttl else ''),
                         method='PUT', body=value, headers={'Authorization': 'Bearer ' + os.environ['CF_API_TOKEN']})
        if result['http_status'] != 200 or not result['body'].get('success'):
            raise RuntimeError('kv_write_failed:' + name)
        if not kv_readback_eventually(kv_get, name, value):
            raise RuntimeError('kv_readback_failed:' + name)

    def _rollback_read(key):
        last_exc = None
        for attempt in range(ROLLBACK_IO_RETRIES + 1):
            try:
                return read(key)
            except Exception as exc:
                last_exc = exc
                if attempt < ROLLBACK_IO_RETRIES:
                    time.sleep(ROLLBACK_IO_RETRY_DELAY_S)
        raise last_exc

    def _rollback_readback_eventually(key, expected_value, own_vals):
        deadline = time.monotonic() + KV_READBACK_WINDOW_SECONDS
        while True:
            try:
                reply = kv_get(key)
            except Exception:
                reply = {'http_status': 503, 'body': None}
            if reply.get('http_status') == 200:
                body = reply.get('body')
                if body == expected_value:
                    return True
                if body not in own_vals:
                    raise RuntimeError('production_config_changed_before_rollback_write:' + key)
            if time.monotonic() >= deadline:
                return False
            time.sleep(KV_READBACK_INTERVAL_SECONDS)

    def _rollback_put(key, value, own_vals):
        """Write rollback `value` for `key`, waiting past KV's ~60s edge cache and re-reading
        BEFORE every PUT attempt so a stale cached read can never skip a needed rollback AND
        a retry can NEVER overwrite a foreign writer's value (CR r4 Must-Fix #1 + CR r5 Must-Fix #1)."""
        last_exc = None
        for attempt in range(ROLLBACK_IO_RETRIES + 1):
            # Wait past KV's ~60s edge cache before reading live state (first attempt & every retry).
            time.sleep(KV_EDGE_CACHE_SETTLE_SECONDS)
            # Re-read BEFORE every attempt; if unreadable, refuse to blind-PUT.
            live_val = _rollback_read(key)
            if live_val == value:
                return
            if live_val not in own_vals:
                raise RuntimeError('production_config_changed_before_rollback_write:' + key)
            try:
                result = request(
                    endpoint + quote(key, safe=''),
                    method='PUT', body=value,
                    headers={'Authorization': 'Bearer ' + os.environ['CF_API_TOKEN']},
                )
                if result['http_status'] != 200 or not result['body'].get('success'):
                    raise RuntimeError('kv_write_failed:' + key)
                if _rollback_readback_eventually(key, value, own_vals):
                    return
                raise RuntimeError('kv_readback_failed:' + key)
            except RuntimeError as exc:
                if str(exc).startswith('production_config_changed_before_rollback_write:'):
                    raise
                last_exc = exc
            except Exception as exc:
                last_exc = exc
            if attempt < ROLLBACK_IO_RETRIES:
                time.sleep(ROLLBACK_IO_RETRY_DELAY_S)
        raise last_exc

    def make_post_risk_view(require_no_repair: bool):
        return worker_risk_view_reader(lambda timeout: request(
            os.environ['STOCKVISION_WORKER_URL'].rstrip('/') + '/api/admin/risk-config',
            headers={'Authorization': 'Bearer ' + os.environ['STOCKVISION_AUTH_TOKEN']}, timeout=timeout),
            require_no_repair=require_no_repair)

    at = datetime.now(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')
    receipt = {'status': 'writing', 'started_at': at, **plan, 'raw_values_before': current,
               'completed_steps': [], 'rollback_steps': [], 'snapshot_ids': []}
    save(out, stem + '-receipt.json', receipt)

    completed_steps = []
    own_vals_by_key = {k: [current[k]] for k in active_keys}
    step_risk_before = risk_before
    for s, t, fwd_writes, rb_writes, step_plan in planned_steps:
        current_step_written = []
        try:
            for key, frm, to_val in fwd_writes:
                if key == 'trading:config':
                    step_at = datetime.now(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')
                    snap_id = _write_trading_config_snapshot(
                        frm, to_val, at=step_at,
                        source_tag='operator_verified_l4_policy_' + label(s) + '_to_' + label(t),
                        push_id=step_plan['grant_checksum'], kv_get=kv_get, put=put,
                    )
                    receipt['snapshot_ids'].append(snap_id)
                if read(key) != frm:
                    raise RuntimeError('production_config_changed_before_write:' + key)
                if frm not in own_vals_by_key.setdefault(key, []):
                    own_vals_by_key[key].append(frm)
                if to_val not in own_vals_by_key[key]:
                    own_vals_by_key[key].append(to_val)
                current_step_written.append((key, frm, to_val))
                put(key, to_val)
                save(out, stem + '-receipt.json', receipt)

            sealed_after = sealed_plans(paper)
            if digest(sealed_before) != digest(sealed_after):
                raise RuntimeError('sealed_plans_changed_during_activation')
            worker_after = verify_worker_risk_step(
                make_post_risk_view(require_no_repair=(t > s or s == t)), step_risk_before, chain, s, t)
            raw_after_map = {k: read(k) for k in active_keys}
            if any(raw_after_map[k] != states[t][k] for k in active_keys):
                raise RuntimeError('kv_readback_failed:' + chain_label(s, t))
            verify_risk_step_readbacks(chain, s, t, raw_after=raw_after_map['trading:risk_config'], worker_after=worker_after)
            expected = grant_for(t)['configuration']
            actual = current_execution_configuration()
            if digest(runtime_configuration_identity(actual)) != digest(runtime_configuration_identity(expected)):
                raise RuntimeError('runtime_configuration_not_expected_grant')
            selected = verify_active_approval(grants[0]['admission'])
            if selected['approval_checksum'] != step_plan['grant_checksum']:
                raise RuntimeError('production_bundle_grant_not_switched')

            step_risk_before = worker_after
            current_step_written = []
            completed_steps.append((s, t, rb_writes))
            receipt['completed_steps'].append({'from': label(s), 'to': label(t), 'grant_checksum': selected['approval_checksum']})
            save(out, stem + '-receipt.json', receipt)
        except BaseException as step_exc:   # Ctrl-C too: a completed step never stays behind on its own
            step_reason = _format_exc_reason(step_exc)
            rollback_warnings = []

            def _try_save_receipt():
                try:
                    save(out, stem + '-receipt.json', receipt)
                except Exception as save_exc:
                    rollback_warnings.append(f'receipt_save_failed:{_format_exc_reason(save_exc)}')

            # Build reverse rollback sequence: partial current step first, then completed steps in reverse order.
            rollback_plan = []
            if current_step_written:
                partial_rb = [(k, to_v, frm_v) for k, frm_v, to_v in reversed(current_step_written)]
                rollback_plan.append((t, s, partial_rb))
            for prev_s, prev_t, prev_rb_writes in reversed(completed_steps):
                rollback_plan.append((prev_t, prev_s, prev_rb_writes))

            if not rollback_plan:
                stopped_at = _detect_stopped_state(states, active_keys, _rollback_read, label, fallback=label(start_idx))
                receipt.update(status='failed_before_write', failed_step=chain_label(s, t),
                               failure_reason=step_reason, stopped_at=stopped_at,
                               completed_at=datetime.now(timezone.utc).isoformat())
                _try_save_receipt()
                if rollback_warnings:
                    receipt['rollback_warnings'] = rollback_warnings
                stderr_summary = {
                    'status': 'failed_before_write',
                    'failed_step': chain_label(s, t),
                    'rolled_back': [],
                    'not_rolled_back': [],
                    'stopped_at': stopped_at,
                }
                if rollback_warnings:
                    stderr_summary['rollback_warnings'] = rollback_warnings
                print(json.dumps(stderr_summary), file=sys.stderr)
                raise RuntimeError(
                    f'chain_step_failed_before_write:failed_step={chain_label(s, t)}:stopped_at={stopped_at}:reason={step_reason}'
                ) from step_exc

            # Undo every KV write first, verify afterwards:
            # - Retry transient KV read/write errors (up to ROLLBACK_IO_RETRIES); NEVER retry or overwrite a foreign value.
            # - Best-effort snapshot & receipt writes NEVER interrupt rollback (logged to rollback_warnings).
            # - Any single-key failure continues restoring remaining keys; reports exact rolled_back / not_rolled_back / stopped_at.
            receipt['status'] = 'rolling_back'
            kv_restored = False
            rolled_back_entries = []
            failed_rollback_entries = []
            first_rb_failure = None
            rb_from, rb_to = rollback_plan[0][:2]
            try:
                for rb_from, rb_to, rb_list in rollback_plan:
                    step_had_failure = False
                    for key, cur_val, restore_val in rb_list:
                        try:
                            key_own_vals = list(own_vals_by_key.get(key, ()))
                            for candidate in (cur_val, restore_val):
                                if candidate not in key_own_vals:
                                    key_own_vals.append(candidate)
                            _rollback_put(key, restore_val, key_own_vals)
                            rolled_back_entries.append({
                                'step': chain_label(rb_from, rb_to),
                                'key': key,
                                'status': 'kv_restored',
                            })
                            if key == 'trading:config':
                                try:
                                    rb_at = datetime.now(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')
                                    snap_id = _write_trading_config_snapshot(
                                        cur_val, restore_val, at=rb_at,
                                        source_tag='operator_verified_l4_policy_auto_rollback_' + label(rb_from) + '_to_' + label(rb_to),
                                        push_id=grant_for(rb_to)['approval_checksum'], kv_get=kv_get, put=put,
                                    )
                                    receipt['snapshot_ids'].append(snap_id)
                                except Exception as snap_exc:
                                    rollback_warnings.append(
                                        f'rollback_snapshot_failed:{chain_label(rb_from, rb_to)}:{_format_exc_reason(snap_exc)}'
                                    )
                        except Exception as key_exc:
                            step_had_failure = True
                            failed_rollback_entries.append({
                                'step': chain_label(rb_from, rb_to),
                                'key': key,
                                'reason': _format_exc_reason(key_exc),
                            })
                            if first_rb_failure is None:
                                first_rb_failure = (rb_from, rb_to, key_exc)
                    receipt['rollback_steps'].append({
                        'from': label(rb_from), 'to': label(rb_to),
                        'status': 'rollback_step_failed' if step_had_failure else 'kv_restored',
                        'grant_checksum': grant_for(rb_to)['approval_checksum'],
                    })
                    _try_save_receipt()

                if failed_rollback_entries:
                    time.sleep(KV_EDGE_CACHE_SETTLE_SECONDS)
                    live_now = {}
                    for k in active_keys:
                        try:
                            live_now[k] = _rollback_read(k)
                        except Exception:
                            live_now[k] = None
                    if not all(live_now[k] == states[start_idx][k] for k in active_keys):
                        rb_from, rb_to, fail_exc = first_rb_failure
                        raise fail_exc

                kv_restored = True
                rb_from, rb_to = rollback_plan[0][0], start_idx
                # Wait past KV's ~60s edge cache before final readback confirmation so stale cached
                # values can never report an un-rolled-back key as cleanly restored (CR r5 Must-Fix #1).
                time.sleep(KV_EDGE_CACHE_SETTLE_SECONDS)
                if any(_rollback_read(k) != states[start_idx][k] for k in active_keys):
                    raise RuntimeError('rollback_kv_readback_mismatch:' + label(start_idx))
                _poll_worker_risk_view(make_post_risk_view(require_no_repair=False), lambda view: view == risk_before)
                rb_expected = grant_for(start_idx)
                if (digest(runtime_configuration_identity(current_execution_configuration()))
                        != digest(runtime_configuration_identity(rb_expected['configuration']))):
                    raise RuntimeError('rollback_runtime_configuration_mismatch:' + label(start_idx))
                if verify_active_approval(grants[0]['admission'])['approval_checksum'] != rb_expected['approval_checksum']:
                    raise RuntimeError('rollback_grant_mismatch:' + label(start_idx))
                for row in receipt['rollback_steps']:
                    if row['status'] == 'kv_restored':
                        row['status'] = 'rolled_back_readback_verified'
                _try_save_receipt()
            except BaseException as rb_exc:
                rb_reason = _format_exc_reason(rb_exc)
                stopped_at = _detect_stopped_state(
                    states, active_keys, _rollback_read, label,
                    fallback='during_rollback_' + chain_label(rb_from, rb_to),
                )
                receipt.update(
                    status='rollback_unverified' if kv_restored else 'rollback_failed',
                    failed_step=chain_label(s, t),
                    failure_reason=step_reason,
                    rollback_failed_step=chain_label(rb_from, rb_to),
                    rollback_failure_reason=rb_reason,
                    rolled_back_keys=rolled_back_entries,
                    failed_rollback_keys=failed_rollback_entries,
                    rollback_warnings=rollback_warnings,
                    stopped_at=stopped_at,
                    completed_at=datetime.now(timezone.utc).isoformat(),
                )
                _try_save_receipt()
                stderr_summary = {
                    'status': receipt['status'],
                    'failed_step': chain_label(s, t),
                    'rollback_failed_step': chain_label(rb_from, rb_to),
                    'rolled_back': rolled_back_entries,
                    'not_rolled_back': failed_rollback_entries,
                    'stopped_at': stopped_at,
                }
                if rollback_warnings:
                    stderr_summary['rollback_warnings'] = rollback_warnings
                print(json.dumps(stderr_summary), file=sys.stderr)
                raise RuntimeError(
                    f'chain_{receipt["status"]}:failed_step={chain_label(s, t)}'
                    f':rollback_failed_at={chain_label(rb_from, rb_to)}'
                    f':stopped_at={stopped_at}:reason={rb_reason}'
                ) from rb_exc

            raw_final_rb = {k: _rollback_read(k) for k in active_keys}
            receipt.update(
                status='rolled_back_after_step_failure',
                failed_step=chain_label(s, t),
                failure_reason=step_reason,
                rolled_back_to=label(start_idx),
                rolled_back_keys=rolled_back_entries,
                failed_rollback_keys=failed_rollback_entries,
                rollback_warnings=rollback_warnings,
                stopped_at=label(start_idx),
                raw_values_after=raw_final_rb,
                completed_at=datetime.now(timezone.utc).isoformat(),
            )
            _try_save_receipt()
            stderr_summary = {
                'status': 'rolled_back_after_step_failure',
                'failed_step': chain_label(s, t),
                'rolled_back_to': label(start_idx),
                'rolled_back': rolled_back_entries,
                'not_rolled_back': failed_rollback_entries,
                'stopped_at': label(start_idx),
            }
            if rollback_warnings:
                stderr_summary['rollback_warnings'] = rollback_warnings
            print(json.dumps(stderr_summary), file=sys.stderr)
            raise RuntimeError(
                f'chain_step_failed_and_rolled_back:failed_step={chain_label(s, t)}'
                f':rolled_back_to={label(start_idx)}:reason={step_reason}'
            ) from step_exc

    raw_after_final = {k: read(k) for k in active_keys}
    final_grant = grant_for(target_idx)
    receipt.update(
        status='config_written_readback_verified',
        completed_at=datetime.now(timezone.utc).isoformat(),
        selected_grant_checksum=final_grant['approval_checksum'],
        raw_values_after=raw_after_final,
        sealed_plans_written=0,
        sealed_plans_checksum_before_after=digest(sealed_before),
        worker_effective_risk_config_unchanged=True,
        real_order_writes=0,
        scope='paper',
    )
    try:
        save(out, stem + '-receipt.json', receipt)
    except Exception as save_exc:
        print(
            json.dumps({
                'status': 'config_written_readback_verified',
                'notice': '設定已完成並驗證，但最後一份收據寫入磁碟失敗',
                'from': receipt['from'],
                'to': receipt['to'],
                'selected_grant_checksum': receipt['selected_grant_checksum'],
                'receipt_save_error': _format_exc_reason(save_exc),
            }, ensure_ascii=False),
            file=sys.stderr,
        )
        raise
    summary = {
        'status': receipt['status'],
        'from': receipt['from'],
        'to': receipt['to'],
        'completed_steps': receipt['completed_steps'],
        'snapshot_ids': receipt['snapshot_ids'],
        'selected_grant_checksum': receipt['selected_grant_checksum'],
    }
    if 'manifest_update_required' in receipt:
        summary['manifest_update_required'] = receipt['manifest_update_required']
    print(json.dumps(summary))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('command', choices=('prepare', *LINK_COMMANDS, 'grant', 'activate', 'activate-chain'))
    parser.add_argument('--workspace-root', type=Path, required=True, help='holds audits/pipeline-nightly-20261013')
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--controller', type=Path, default=REPO / 'ml-controller')
    parser.add_argument('--engineering-receipt', type=Path)
    parser.add_argument('--source-reference')
    parser.add_argument('--source-grant', type=Path)
    parser.add_argument('--admission-dir', type=Path,
                        help='grant/activate/activate-chain: new-grant admission dir; its native-paper.cjs becomes NATIVE_PAPER_RUNNER')
    parser.add_argument('--authorization',
                        help='grant/activate/activate-chain: verbatim Wei authorization text (required in runbook operations)')
    parser.add_argument('--cost-objective', choices=('single_side_v1', 'entry_round_trip_v1'))
    parser.add_argument('--covariance-estimator', choices=('pairwise_fallback_v1', 'constant_correlation_lw_v1'),
                        help='prepare-covariance-estimator: target l4Distribution.sealedExecution.covariance_estimator value')
    parser.add_argument('--remove-covariance-estimator', action='store_true',
                        help='prepare-covariance-estimator (SA #2): remove covariance_estimator so identity equals pre-enable policy')
    parser.add_argument('--delisting-auto-sell', choices=('true', 'false'),
                        help='prepare-delisting-auto-sell: target trading:config.delistingAutoSell.enabled boolean')
    parser.add_argument('--set', action='append', default=[], metavar='KEY=JSON')
    parser.add_argument('--risk-set', action='append', default=[], metavar='SECTION.KEY=JSON',
                        help='prepare-risk: an absent trading:risk_config field and its value')
    parser.add_argument('--risk-nested-set', action='append', default=[], metavar='SECTION.PATH=JSON',
                        help='prepare-risk-nested-add: an absent nested trading:risk_config field and its JSON value')
    parser.add_argument('--risk-nested-file', type=Path, metavar='NESTED_FIELDS_JSON',
                        help='prepare-risk-nested-add: JSON object mapping dotted risk_config paths to values')
    parser.add_argument('--risk-remove', action='append', default=[], metavar='SECTION.PATH',
                        help='prepare-risk-retired-remove: a retired trading:risk_config dotted leaf path to delete')
    parser.add_argument('--risk-change', action='append', default=[], metavar='SECTION.KEY=FROM:TO',
                        help='prepare-risk-value: an existing whitelisted trading:risk_config field change FROM:TO')
    parser.add_argument('--fees-set', action='append', default=[], metavar='KEY=JSON',
                        help='prepare-fees: an absent trading:config.fees field and its value')
    parser.add_argument('--position-set', action='append', default=[], metavar='KEY=JSON',
                        help='prepare-position: an absent trading:config.position field and its validated JSON value')
    parser.add_argument('--swing-entry-set', action='append', default=[], metavar='KEY=JSON',
                        help='prepare-swing-entry: an absent trading:config.position.swingEntry field and its JSON value')
    parser.add_argument('--swing-entry-change', action='append', default=[], metavar='KEY=FROM_JSON:TO_JSON',
                        help='prepare-swing-entry-value: an existing trading:config.position.swingEntry field change FROM:TO')
    parser.add_argument('--opb-file', type=Path, metavar='OPB_V3_JSON',
                        help='prepare-opb: the complete v3 opb block (approved_policy_identity is derived)')
    parser.add_argument('--to', help='source, or the 1-based grant index to step to')
    parser.add_argument('--execute', action='store_true')
    parser.add_argument('--continue-from', type=Path, metavar='POLICY_CHAIN_JSON',
                        help='prepare-change: start a new chain from packet --step of a live release chain')
    parser.add_argument('--step', type=int, help='with --continue-from: the activated step k (1..n)')
    args = parser.parse_args()
    if ((args.continue_from is None) != (args.step is None)
            or args.continue_from and args.command not in LINK_COMMANDS):
        raise SystemExit('--continue-from and --step go together, with ' + ' / '.join(LINK_COMMANDS) + ' only')
    if bool(args.fees_set) != (args.command == 'prepare-fees'):
        raise SystemExit('--fees-set goes with prepare-fees, and prepare-fees needs it')
    if bool(args.position_set) != (args.command == 'prepare-position'):
        raise SystemExit('--position-set goes with prepare-position, and prepare-position needs it')
    if bool(args.swing_entry_set) != (args.command == 'prepare-swing-entry'):
        raise SystemExit('--swing-entry-set goes with prepare-swing-entry, and prepare-swing-entry needs it')
    if bool(args.swing_entry_change) != (args.command == 'prepare-swing-entry-value'):
        raise SystemExit('--swing-entry-change goes with prepare-swing-entry-value, and prepare-swing-entry-value needs it')
    if bool(args.risk_change) != (args.command == 'prepare-risk-value'):
        raise SystemExit('--risk-change goes with prepare-risk-value, and prepare-risk-value needs it')
    if (bool(args.risk_nested_set) or args.risk_nested_file is not None) != (args.command == 'prepare-risk-nested-add'):
        raise SystemExit('--risk-nested-set / --risk-nested-file go with prepare-risk-nested-add, and prepare-risk-nested-add needs at least one')
    if bool(args.risk_remove) != (args.command == 'prepare-risk-retired-remove'):
        raise SystemExit('--risk-remove goes with prepare-risk-retired-remove, and prepare-risk-retired-remove needs it')
    if (args.opb_file is None) != (args.command != 'prepare-opb'):
        raise SystemExit('--opb-file goes with prepare-opb, and prepare-opb needs it')
    if args.command == 'prepare-covariance-estimator':
        if (args.covariance_estimator is not None) == args.remove_covariance_estimator:
            raise SystemExit('prepare-covariance-estimator needs exactly one of --covariance-estimator or --remove-covariance-estimator')
    elif args.covariance_estimator is not None or args.remove_covariance_estimator:
        raise SystemExit('--covariance-estimator / --remove-covariance-estimator go with prepare-covariance-estimator only')
    if (args.delisting_auto_sell is None) != (args.command != 'prepare-delisting-auto-sell'):
        raise SystemExit('--delisting-auto-sell goes with prepare-delisting-auto-sell, and prepare-delisting-auto-sell needs it')
    if args.authorization is not None and args.command not in ('grant', 'activate', 'activate-chain'):
        raise SystemExit('--authorization goes with grant / activate / activate-chain only')
    if args.command == 'activate-chain' and args.execute and args.to is None:
        raise SystemExit('activate-chain --execute needs explicit --to source|1..n')
    if args.command in ('grant', 'activate', 'activate-chain'):
        if not args.admission_dir:
            raise SystemExit(args.command + ' needs --admission-dir (sets NATIVE_PAPER_RUNNER to the release bundle)')
        use_admission_bundle(args.admission_dir)
        bind_admission(args.admission_dir, 'activate' if args.command == 'activate-chain' else args.command,
                       source_grant=args.source_grant, controller=args.controller,
                       out=args.out.resolve(), authorization=args.authorization)
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=True)
    sys.path[:0] = [str(args.workspace_root / 'audits/pipeline-nightly-20261013'), str(args.controller)]
    os.environ['CLOUDSDK_PYTHON'] = sys.executable
    from runtime_context import load_environment, kv_get, request, gc
    release = load_environment()
    from services.paired_nav_journal import digest

    def read(key):
        reply = kv_get(key)
        if reply['http_status'] != 200:
            raise RuntimeError('kv_read_failed:' + key)
        return reply['body']

    # GET /api/admin/risk-config with a per-request timeout (worker() has none below 120 s); only a
    # KV-backed 200 view counts, never the Worker's FAIL_CLOSED one.
    risk_view = worker_risk_view_reader(lambda timeout: request(
        os.environ['STOCKVISION_WORKER_URL'].rstrip('/') + '/api/admin/risk-config',
        headers={'Authorization': 'Bearer ' + os.environ['STOCKVISION_AUTH_TOKEN']}, timeout=timeout))

    if args.command in ('prepare', *LINK_COMMANDS) and (
            not args.engineering_receipt or not (args.source_reference or '').strip()):
        raise SystemExit(args.command + ' needs --engineering-receipt and --source-reference')
    if args.command == 'prepare':
        if not args.cost_objective:
            raise SystemExit('prepare needs --cost-objective (no default: it is a policy decision)')
        if (out / 'policy-chain.json').exists():
            raise SystemExit('policy-chain.json exists; start a new --out for a new chain')
        from services.l4_release_packet import S_ALLOCATOR_RETURN_HISTORY_LOOKBACK, prepare_policy_v2_packet
        from services.worker_config_client import load_active_trading_config
        raw, risk = read('trading:config'), read('trading:risk_config')
        merged = load_active_trading_config()
        # Worker `effective` = DEFAULT_RISK_CONFIG merged under raw; absent raw keys carry the defaults.
        effective = read_worker_risk_view(risk_view)
        packet = prepare_policy_v2_packet(raw_config=raw, merged_config=merged, risk_config=risk,
            risk_defaults=effective, lookback=S_ALLOCATOR_RETURN_HISTORY_LOOKBACK,
            cost_objective=args.cost_objective,
            engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
        if read('trading:config') != raw or read('trading:risk_config') != risk:
            raise RuntimeError('configuration_changed_during_prepare')
        packet['worker_effective_risk_config'] = effective
        packet['controller_source_sha'] = release['source_sha']
        save(out, 'policy-chain.json', [packet])
        print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'chain_length': 1,
                          'next_policy_identity': packet['approved_policy_identity'],
                          'cost_objective': packet['activation']['cost_objective'],
                          'risk_config_filled_fields': packet['activation']['risk_config_filled_fields']}))
        return

    if args.continue_from:
        # A release made while the live chain sits at Pk starts a new chain from Pk: old packet k is
        # the previous link but not part of the new chain, so new chain[0].rollback_config = Pk raw.
        if (out / 'policy-chain.json').exists():
            raise SystemExit('policy-chain.json exists; start a new --out for a continued chain')
        from services.l4_policy_activation import chain_states
        previous_raw = args.continue_from.read_bytes()
        previous_chain = json.loads(previous_raw)
        if not isinstance(previous_chain, list) or not 1 <= args.step <= len(previous_chain):
            raise SystemExit('--step must name a packet of the --continue-from chain (1..n)')
        chain_states(previous_chain)
        chain, previous = [], previous_chain[args.step - 1]
    elif args.command in LINK_COMMANDS and args.command != 'prepare-change' and not (out / 'policy-chain.json').exists():
        chain, previous = [], None   # first link: starts at the live step (S)
    else:
        chain = load(out / 'policy-chain.json')
        previous = chain[-1] if args.command in LINK_COMMANDS else None
    if args.command == 'prepare-fees':
        from services.l4_release_packet import prepare_policy_fees_packet
        fields = {}
        for item in args.fees_set:
            key, sep, value = item.partition('=')
            if not sep or key in fields:
                raise SystemExit('--fees-set needs distinct KEY=JSON items')
            fields[key] = load_explicit_json_text(value)
        if previous is None:
            from services.worker_config_client import load_active_trading_config
            raw, risk = read('trading:config'), read('trading:risk_config')
            merged = load_active_trading_config()
            packet = prepare_policy_fees_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                fees_fields=fields, engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
            if read('trading:config') != raw or read('trading:risk_config') != risk:
                raise RuntimeError('configuration_changed_during_prepare')
        else:
            packet = prepare_policy_fees_packet(raw_config=previous['next_config'],
                merged_config=previous['next_merged_config'], risk_config=previous['next_risk_config'],
                fees_fields=fields, engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
        packet['controller_source_sha'] = release['source_sha']
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'chain_length': len(chain) + 1,
                          'fees_added_fields': fields, 'next_policy_identity': packet['approved_policy_identity']}))
        return
    if args.command == 'prepare-position':
        from services.l4_release_packet import prepare_policy_position_packet
        fields = {}
        for item in args.position_set:
            key, sep, value = item.partition('=')
            if not sep or key in fields:
                raise SystemExit('--position-set needs distinct KEY=JSON items')
            fields[key] = load_explicit_json_text(value, flag='--position-set')
        if previous is None:
            from services.worker_config_client import load_active_trading_config
            raw, risk = read('trading:config'), read('trading:risk_config')
            merged = load_active_trading_config()
            packet = prepare_policy_position_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                position_fields=fields, engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
            if read('trading:config') != raw or read('trading:risk_config') != risk:
                raise RuntimeError('configuration_changed_during_prepare')
        else:
            packet = prepare_policy_position_packet(raw_config=previous['next_config'],
                merged_config=previous['next_merged_config'], risk_config=previous['next_risk_config'],
                position_fields=fields, engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
        packet['controller_source_sha'] = release['source_sha']
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'chain_length': len(chain) + 1,
                          'position_added_fields': fields, 'next_policy_identity': packet['approved_policy_identity']}))
        return
    if args.command == 'prepare-swing-entry':
        from services.l4_release_packet import prepare_policy_swing_entry_packet
        fields = {}
        for item in args.swing_entry_set:
            key, sep, value = item.partition('=')
            if not sep or key in fields:
                raise SystemExit('--swing-entry-set needs distinct KEY=JSON items')
            fields[key] = load_explicit_json_text(value, flag='--swing-entry-set')
        if previous is None:
            from services.worker_config_client import load_active_trading_config
            raw, risk = read('trading:config'), read('trading:risk_config')
            merged = load_active_trading_config()
            packet = prepare_policy_swing_entry_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                swing_entry_fields=fields, engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
            if read('trading:config') != raw or read('trading:risk_config') != risk:
                raise RuntimeError('configuration_changed_during_prepare')
        else:
            packet = prepare_policy_swing_entry_packet(raw_config=previous['next_config'],
                merged_config=previous['next_merged_config'], risk_config=previous['next_risk_config'],
                swing_entry_fields=fields, engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
        packet['controller_source_sha'] = release['source_sha']
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'chain_length': len(chain) + 1,
                          'swing_entry_added_fields': fields, 'next_policy_identity': packet['approved_policy_identity']}))
        return
    if args.command == 'prepare-swing-entry-value':
        from services.l4_release_packet import prepare_policy_swing_entry_value_packet
        changes = {}
        for item in args.swing_entry_change:
            key, spec = parse_swing_entry_change_arg(item)
            if key in changes:
                raise SystemExit('--swing-entry-change needs distinct KEY=FROM_JSON:TO_JSON items')
            changes[key] = spec
        if previous is None:
            from services.worker_config_client import load_active_trading_config
            raw, risk = read('trading:config'), read('trading:risk_config')
            merged = load_active_trading_config()
            packet = prepare_policy_swing_entry_value_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                swing_entry_changes=changes, engineering_receipt=load(args.engineering_receipt),
                source_reference=args.source_reference)
            if read('trading:config') != raw or read('trading:risk_config') != risk:
                raise RuntimeError('configuration_changed_during_prepare')
        else:
            packet = prepare_policy_swing_entry_value_packet(raw_config=previous['next_config'],
                merged_config=previous['next_merged_config'], risk_config=previous['next_risk_config'],
                swing_entry_changes=changes, engineering_receipt=load(args.engineering_receipt),
                source_reference=args.source_reference)
        packet['controller_source_sha'] = release['source_sha']
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'chain_length': len(chain) + 1,
                          'swing_entry_changed_fields': changes, 'next_policy_identity': packet['approved_policy_identity']}))
        return
    if args.command == 'prepare-risk':
        from services.l4_release_packet import prepare_policy_risk_packet
        fields = {}
        for item in args.risk_set:
            key, sep, value = item.partition('=')
            if not sep or key in fields:
                raise SystemExit('--risk-set needs distinct SECTION.KEY=JSON items')
            fields[key] = json.loads(value)
        if previous is None:
            from services.worker_config_client import load_active_trading_config
            raw, risk = read('trading:config'), read('trading:risk_config')
            merged = load_active_trading_config()
            packet = prepare_policy_risk_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                risk_fields=fields, engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
            if read('trading:config') != raw or read('trading:risk_config') != risk:
                raise RuntimeError('configuration_changed_during_prepare')
        else:
            packet = prepare_policy_risk_packet(raw_config=previous['next_config'],
                merged_config=previous['next_merged_config'], risk_config=previous['next_risk_config'],
                risk_fields=fields, engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
        packet['controller_source_sha'] = release['source_sha']
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'chain_length': len(chain) + 1,
                          'risk_config_added_fields': fields, 'next_policy_identity': packet['approved_policy_identity']}))
        return
    if args.command == 'prepare-risk-nested-add':
        from services.l4_release_packet import prepare_policy_risk_nested_add_packet
        fields = {}
        if args.risk_nested_file is not None:
            loaded = load_explicit_json(args.risk_nested_file)
            if not isinstance(loaded, dict) or not loaded:
                raise SystemExit('--risk-nested-file must be a non-empty JSON object')
            fields.update(loaded)
        for item in args.risk_nested_set:
            key, sep, value = item.partition('=')
            if not sep or key in fields:
                raise SystemExit('--risk-nested-set needs distinct SECTION.PATH=JSON items')
            fields[key] = load_explicit_json_text(value, flag='--risk-nested-set')
        if previous is None:
            from services.worker_config_client import load_active_trading_config
            raw, risk = read('trading:config'), read('trading:risk_config')
            merged = load_active_trading_config()
            packet = prepare_policy_risk_nested_add_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                risk_fields=fields, engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
            if read('trading:config') != raw or read('trading:risk_config') != risk:
                raise RuntimeError('configuration_changed_during_prepare')
        else:
            packet = prepare_policy_risk_nested_add_packet(raw_config=previous['next_config'],
                merged_config=previous['next_merged_config'], risk_config=previous['next_risk_config'],
                risk_fields=fields, engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
        packet['controller_source_sha'] = release['source_sha']
        if args.risk_nested_file is not None:
            packet['risk_nested_file_sha256'] = hashlib.sha256(args.risk_nested_file.read_bytes()).hexdigest()
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'chain_length': len(chain) + 1,
                          'risk_config_added_fields': sorted(fields), 'next_policy_identity': packet['approved_policy_identity']}))
        return
    if args.command == 'prepare-risk-retired-remove':
        from services.l4_release_packet import prepare_policy_risk_retired_remove_packet
        removed_paths = []
        for item in args.risk_remove:
            if not item or item in removed_paths:
                raise SystemExit('--risk-remove needs distinct SECTION.PATH items')
            removed_paths.append(item)
        if previous is None:
            from services.worker_config_client import load_active_trading_config
            raw, risk = read('trading:config'), read('trading:risk_config')
            merged = load_active_trading_config()
            packet = prepare_policy_risk_retired_remove_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                removed_paths=removed_paths, engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
            if read('trading:config') != raw or read('trading:risk_config') != risk:
                raise RuntimeError('configuration_changed_during_prepare')
        else:
            packet = prepare_policy_risk_retired_remove_packet(raw_config=previous['next_config'],
                merged_config=previous['next_merged_config'], risk_config=previous['next_risk_config'],
                removed_paths=removed_paths, engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
        packet['controller_source_sha'] = release['source_sha']
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'chain_length': len(chain) + 1,
                          'removed_risk_paths': packet['activation']['removed_risk_paths'], 'next_policy_identity': packet['approved_policy_identity']}))
        return
    if args.command == 'prepare-risk-value':
        from services.l4_release_packet import prepare_policy_risk_value_packet
        changes = {}
        for item in args.risk_change:
            path, spec = parse_risk_change_arg(item)
            if path in changes:
                raise SystemExit('--risk-change needs distinct SECTION.KEY=FROM:TO items')
            changes[path] = spec
        if previous is None:
            from services.worker_config_client import load_active_trading_config
            raw, risk = read('trading:config'), read('trading:risk_config')
            merged = load_active_trading_config()
            packet = prepare_policy_risk_value_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                risk_changes=changes, engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
            if read('trading:config') != raw or read('trading:risk_config') != risk:
                raise RuntimeError('configuration_changed_during_prepare')
        else:
            packet = prepare_policy_risk_value_packet(raw_config=previous['next_config'],
                merged_config=previous['next_merged_config'], risk_config=previous['next_risk_config'],
                risk_changes=changes, engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
        packet['controller_source_sha'] = release['source_sha']
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'chain_length': len(chain) + 1,
                          'risk_config_changed_fields': changes, 'next_policy_identity': packet['approved_policy_identity']}))
        return
    if args.command == 'prepare-opb':
        from services.l4_release_packet import prepare_policy_opb_packet
        opb = load_explicit_json(args.opb_file)
        if previous is None:
            from services.worker_config_client import load_active_trading_config
            raw, risk = read('trading:config'), read('trading:risk_config')
            merged = load_active_trading_config()
            packet = prepare_policy_opb_packet(raw_config=raw, merged_config=merged, risk_config=risk, opb=opb,
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
            if read('trading:config') != raw or read('trading:risk_config') != risk:
                raise RuntimeError('configuration_changed_during_prepare')
        else:
            packet = prepare_policy_opb_packet(raw_config=previous['next_config'],
                merged_config=previous['next_merged_config'], risk_config=previous['next_risk_config'], opb=opb,
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
        packet['controller_source_sha'] = release['source_sha']
        packet['opb_file_sha256'] = hashlib.sha256(args.opb_file.read_bytes()).hexdigest()
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'chain_length': len(chain) + 1,
                          'opb_schema_version': opb['schema_version'],
                          'next_policy_identity': packet['approved_policy_identity']}))
        return
    if args.command == 'prepare-allocation':
        from services.l4_release_packet import prepare_policy_allocation_packet
        if previous is None:
            from services.worker_config_client import load_active_trading_config
            raw, risk = read('trading:config'), read('trading:risk_config')
            merged = load_active_trading_config()
            packet = prepare_policy_allocation_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
            if read('trading:config') != raw or read('trading:risk_config') != risk:
                raise RuntimeError('configuration_changed_during_prepare')
        else:
            packet = prepare_policy_allocation_packet(raw_config=previous['next_config'],
                merged_config=previous['next_merged_config'], risk_config=previous['next_risk_config'],
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
        packet['controller_source_sha'] = release['source_sha']
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'chain_length': len(chain) + 1,
                          'removed_allocation_keys': packet['activation']['removed_allocation_keys'],
                          'next_policy_identity': packet['approved_policy_identity']}))
        return
    if args.command == 'prepare-circuit-scales':
        from services.l4_release_packet import prepare_policy_circuit_scales_packet
        if previous is None:
            from services.worker_config_client import load_active_trading_config
            raw, risk = read('trading:config'), read('trading:risk_config')
            merged = load_active_trading_config()
            packet = prepare_policy_circuit_scales_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
            if read('trading:config') != raw or read('trading:risk_config') != risk:
                raise RuntimeError('configuration_changed_during_prepare')
        else:
            packet = prepare_policy_circuit_scales_packet(raw_config=previous['next_config'],
                merged_config=previous['next_merged_config'], risk_config=previous['next_risk_config'],
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
        packet['controller_source_sha'] = release['source_sha']
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'chain_length': len(chain) + 1,
                          'removed_circuit_paths': packet['activation']['removed_circuit_paths'],
                          'next_policy_identity': packet['approved_policy_identity']}))
        return
    if args.command == 'prepare-circuit-dead-fields':
        from services.l4_release_packet import prepare_policy_circuit_dead_fields_packet
        if previous is None:
            from services.worker_config_client import load_active_trading_config
            raw, risk = read('trading:config'), read('trading:risk_config')
            merged = load_active_trading_config()
            packet = prepare_policy_circuit_dead_fields_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
            if read('trading:config') != raw or read('trading:risk_config') != risk:
                raise RuntimeError('configuration_changed_during_prepare')
        else:
            packet = prepare_policy_circuit_dead_fields_packet(raw_config=previous['next_config'],
                merged_config=previous['next_merged_config'], risk_config=previous['next_risk_config'],
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
        packet['controller_source_sha'] = release['source_sha']
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'chain_length': len(chain) + 1,
                          'removed_circuit_paths': packet['activation']['removed_circuit_paths'],
                          'next_policy_identity': packet['approved_policy_identity']}))
        return
    if args.command == 'prepare-intraday-dead-fields':
        from services.l4_release_packet import prepare_policy_intraday_dead_fields_packet
        if previous is None:
            from services.worker_config_client import load_active_trading_config
            raw, risk = read('trading:config'), read('trading:risk_config')
            merged = load_active_trading_config()
            packet = prepare_policy_intraday_dead_fields_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
            if read('trading:config') != raw or read('trading:risk_config') != risk:
                raise RuntimeError('configuration_changed_during_prepare')
        else:
            packet = prepare_policy_intraday_dead_fields_packet(raw_config=previous['next_config'],
                merged_config=previous['next_merged_config'], risk_config=previous['next_risk_config'],
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
        packet['controller_source_sha'] = release['source_sha']
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'chain_length': len(chain) + 1,
                          'removed_intraday_keys': packet['activation']['removed_intraday_keys'],
                          'next_policy_identity': packet['approved_policy_identity']}))
        return
    if args.command == 'prepare-adaptive-meta':
        from services.l4_release_packet import prepare_policy_adaptive_meta_packet
        if previous is None:
            from services.worker_config_client import load_active_trading_config
            raw, risk, adaptive = read('trading:config'), read('trading:risk_config'), read('ml:adaptive_params')
            merged = load_active_trading_config()
            packet = prepare_policy_adaptive_meta_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                adaptive_params=adaptive,
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
            if (read('trading:config') != raw or read('trading:risk_config') != risk
                    or read('ml:adaptive_params') != adaptive):
                raise RuntimeError('configuration_changed_during_prepare')
        else:
            prior_adaptive = next((p['next_adaptive_params'] for p in reversed(chain) if 'next_adaptive_params' in p), None)
            if prior_adaptive is None and previous and 'next_adaptive_params' in previous:
                prior_adaptive = previous['next_adaptive_params']
            live_adaptive = read('ml:adaptive_params') if prior_adaptive is None else prior_adaptive
            packet = prepare_policy_adaptive_meta_packet(raw_config=previous['next_config'],
                merged_config=previous['next_merged_config'], risk_config=previous['next_risk_config'],
                adaptive_params=live_adaptive,
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
            if prior_adaptive is None and read('ml:adaptive_params') != live_adaptive:
                raise RuntimeError('configuration_changed_during_prepare')
        packet['controller_source_sha'] = release['source_sha']
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'chain_length': len(chain) + 1,
                          'adaptive_meta_changed_fields': packet['activation']['adaptive_meta_changed_fields'],
                          'next_policy_identity': packet['approved_policy_identity']}))
        return
    if args.command == 'prepare-drawdown-halt':
        from services.l4_release_packet import prepare_policy_drawdown_halt_packet
        if previous is None:
            from services.worker_config_client import load_active_trading_config
            raw, risk = read('trading:config'), read('trading:risk_config')
            merged = load_active_trading_config()
            packet = prepare_policy_drawdown_halt_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
            if read('trading:config') != raw or read('trading:risk_config') != risk:
                raise RuntimeError('configuration_changed_during_prepare')
        else:
            packet = prepare_policy_drawdown_halt_packet(raw_config=previous['next_config'],
                merged_config=previous['next_merged_config'], risk_config=previous['next_risk_config'],
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
        packet['controller_source_sha'] = release['source_sha']
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'chain_length': len(chain) + 1,
                          'moved_value': packet['activation']['moved_value'],
                          'risk_config_added_fields': packet['activation']['risk_config_added_fields'],
                          'removed_circuit_paths': packet['activation']['removed_circuit_paths'],
                          'next_policy_identity': packet['approved_policy_identity']}))
        return
    if args.command == 'prepare-covariance-estimator':
        from services.l4_release_packet import prepare_policy_covariance_estimator_packet
        worker_schema_check = (
            {'checked_fields': [], 'live_worker_sha': None}
            if args.remove_covariance_estimator
            else require_live_worker_recognizes_config_fields(
                ('l4Distribution.sealedExecution.covariance_estimator',), request_fn=request,
            )
        )
        controller_r1_solver_check = (
            require_live_controller_r1_solver_fix(release.get('source_sha'), release=release)
            if (not args.remove_covariance_estimator and args.covariance_estimator == R1_COVARIANCE_ESTIMATOR)
            else None
        )
        if previous is None:
            from services.worker_config_client import load_active_trading_config
            raw, risk = read('trading:config'), read('trading:risk_config')
            merged = load_active_trading_config()
            packet = prepare_policy_covariance_estimator_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                covariance_estimator=args.covariance_estimator, remove=args.remove_covariance_estimator,
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
            if read('trading:config') != raw or read('trading:risk_config') != risk:
                raise RuntimeError('configuration_changed_during_prepare')
        else:
            packet = prepare_policy_covariance_estimator_packet(raw_config=previous['next_config'],
                merged_config=previous['next_merged_config'], risk_config=previous['next_risk_config'],
                covariance_estimator=args.covariance_estimator, remove=args.remove_covariance_estimator,
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
        packet['controller_source_sha'] = release['source_sha']
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        payload = {
            'status': 'prepared_locally',
            'cloud_writes': 0,
            'chain_length': len(chain) + 1,
            'action': 'remove' if args.remove_covariance_estimator else 'set',
            'covariance_estimator': None if args.remove_covariance_estimator else args.covariance_estimator,
            'previous_policy_identity': packet['previous_policy_identity'],
            'next_policy_identity': packet['approved_policy_identity'],
            'worker_schema_check': worker_schema_check,
            'manifest_update_required': manifest_update_notice('l4Distribution.sealedExecution.covariance_estimator'),
        }
        if controller_r1_solver_check is not None:
            payload['controller_r1_solver_check'] = controller_r1_solver_check
        print(json.dumps(payload))
        return
    if args.command == 'prepare-delisting-auto-sell':
        from services.l4_release_packet import prepare_policy_delisting_auto_sell_packet
        worker_schema_check = require_live_worker_recognizes_config_fields(
            ('delistingAutoSell.enabled',), request_fn=request,
        )
        enabled = args.delisting_auto_sell == 'true'
        if previous is None:
            from services.worker_config_client import load_active_trading_config
            raw, risk = read('trading:config'), read('trading:risk_config')
            merged = load_active_trading_config()
            packet = prepare_policy_delisting_auto_sell_packet(raw_config=raw, merged_config=merged, risk_config=risk,
                enabled=enabled,
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
            if read('trading:config') != raw or read('trading:risk_config') != risk:
                raise RuntimeError('configuration_changed_during_prepare')
        else:
            packet = prepare_policy_delisting_auto_sell_packet(raw_config=previous['next_config'],
                merged_config=previous['next_merged_config'], risk_config=previous['next_risk_config'],
                enabled=enabled,
                engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
        packet['controller_source_sha'] = release['source_sha']
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        print(json.dumps({
            'status': 'prepared_locally',
            'cloud_writes': 0,
            'chain_length': len(chain) + 1,
            'delisting_auto_sell_enabled': enabled,
            'next_policy_identity': packet['approved_policy_identity'],
            'worker_schema_check': worker_schema_check,
            'manifest_update_required': manifest_update_notice('delistingAutoSell.enabled'),
        }))
        return
    if args.command == 'prepare-change':
        from services.l4_release_packet import prepare_policy_change_packet
        changes = {}
        for item in args.set:
            key, sep, value = item.partition('=')
            if not sep or key in changes:
                raise SystemExit('--set needs distinct KEY=JSON items')
            changes[key] = json.loads(value)
        packet = prepare_policy_change_packet(previous, changes=changes,
            engineering_receipt=load(args.engineering_receipt), source_reference=args.source_reference)
        packet['controller_source_sha'] = release['source_sha']
        if args.continue_from:
            packet['continued_from'] = {'step': args.step, 'activation_checksum': digest(previous['activation']),
                'policy_chain_sha256': hashlib.sha256(previous_raw).hexdigest()}
        save(out, 'policy-chain.json', [*chain, packet])
        print(json.dumps({'status': 'prepared_locally', 'cloud_writes': 0, 'chain_length': len(chain) + 1,
                          'changes': changes, 'next_policy_identity': packet['approved_policy_identity']}))
        return

    from services.active8_paper_admission import validate_runtime_approval
    from services.l4_policy_activation import chain_states, policy_keys, step_writes
    if args.command == 'grant':
        from services.l4_policy_activation import policy_grants
        source = load(args.source_grant)
        grants = policy_grants(source, chain)
        validate_runtime_approval(source, source['admission'])
        for grant in grants:
            validate_runtime_approval(grant, grant['admission'])
        save(out, 'policy-grants.json', grants)
        print(json.dumps({'status': 'grants_validated_locally', 'cloud_writes': 0,
                          'approval_checksums': [g['approval_checksum'] for g in grants]}))
        return

    grants = load(out / 'policy-grants.json')
    behavior = json.loads((args.controller / 'services/native_execution_behavior_release.json').read_text())
    keys = policy_keys(behavior)
    if len(grants) != len(chain) or len(keys) != len(grants):
        raise RuntimeError('grants_not_bound_to_release_chain')
    from services.paired_nav_execution_environment import project_adaptive_params_policy_identity
    expected_adaptive_identity = None
    for count, (grant, packet) in enumerate(zip(grants, chain), 1):
        if 'next_adaptive_identity' in packet:
            expected_adaptive_identity = packet['next_adaptive_identity']
        elif 'next_adaptive_params' in packet:
            expected_adaptive_identity = project_adaptive_params_policy_identity(packet['next_adaptive_params'])
        grant_adaptive = ((grant['configuration'].get('native_execution_policy') or {}).get('frozen_kv') or {}).get('ml:adaptive_params')
        if (grant['configuration']['trading_config'] != packet['next_merged_config']
                or grant['configuration']['risk_config'] != packet['next_risk_config']
                or (expected_adaptive_identity is not None and grant_adaptive != expected_adaptive_identity)
                or grant.get('approved_l4_execution_policy_change')
                != {'activation_checksums': [digest(p['activation']) for p in chain[:count]]}):
            raise RuntimeError('grant_not_bound_to_packet:' + str(count))
    if kv_get(behavior['runtime_admission'])['http_status'] != 200:
        raise RuntimeError('grant_not_staged:runtime_admission')
    for key, grant in zip(keys, grants):
        if kv_get(key)['http_status'] != 200 or read(key) != grant:
            raise RuntimeError('staged_policy_grant_differs:' + key)
        validate_runtime_approval(grant, grant['admission'])
    source_grant = read(behavior['runtime_admission'])
    from services.l4_policy_activation import require_distinct_grant_identities
    require_distinct_grant_identities(source_grant, grants)
    source_config = source_grant['configuration']
    if source_config['risk_config'] != chain[0]['rollback_risk_config']:
        raise RuntimeError('source_grant_not_bound_to_rollback_risk_config')
    if args.command == 'activate' and args.to is None:
        raise SystemExit('activate needs --to source|1..' + str(len(grants)))

    running = []
    for job in json.loads(gc('run', 'jobs', 'list', '--region=' + REGION, '--format=json')):
        name = job['metadata']['name']
        for row in json.loads(gc('run', 'jobs', 'executions', 'list', '--job=' + name, '--region=' + REGION,
                                 '--limit=5', '--format=json')):
            status = row.get('status', {})
            if status.get('runningCount') or status.get('startTime') and not status.get('completionTime'):
                running.append(row['metadata']['name'])
    if running:
        raise RuntimeError('wait_for_inflight_jobs:' + ','.join(running))

    from services.d1_domain_client import client_for_domain
    paper = client_for_domain('paper')
    if args.command == 'activate-chain':
        _run_activate_chain(
            args=args, out=out, chain=chain, grants=grants, source_grant=source_grant,
            release=release, kv_get=kv_get, read=read, request=request, risk_view=risk_view, paper=paper,
        )
        return

    target = 0 if args.to == 'source' else int(args.to)
    active_keys = tuple(chain_states(chain)[0].keys())
    current = {key: read(key) for key in active_keys}
    # One adjacent step; a run resumes only after its own first write landed. Anything else is drift.
    start, pending = step_writes(chain, current, target)
    refuse_incomplete_risk_writes(pending, chain_label(start, target))
    is_forward = target > start
    step_worker_fields = [
        f for key, frm, to_val in pending if key == 'trading:config'
        for f in required_worker_fields_for_transition(frm, to_val, forward=is_forward)
    ]
    worker_schema_check = require_live_worker_recognizes_config_fields(step_worker_fields, request_fn=request)
    enables_r1 = any(
        transition_enables_r1(frm, to_val, forward=is_forward)
        for key, frm, to_val in pending if key == 'trading:config'
    )
    controller_r1_solver_check = (
        require_live_controller_r1_solver_fix(release.get('source_sha'), release=release) if enables_r1 else None
    )
    label = lambda i: 'source' if i == 0 else 'P' + str(i)
    sealed_before = sealed_plans(paper)
    risk_before = read_worker_risk_view(risk_view)
    # A step writes only trading/risk config (or ml:adaptive_params for adaptive-meta links); everything else the target grant pins (sources, native
    # owner, Worker variables) must already be live, or the KV writes below land and the readback
    # check fails after them (e.g. a Worker variable the release retires is still deployed).
    pinned_before_write(
        grants[target - 1]['configuration'] if target else source_config,
        include_adaptive=('ml:adaptive_params' in active_keys),
    )
    plan = {'mode': 'execute' if args.execute else 'dry_run', 'from': label(start), 'to': label(target),
            'writes': [{'key': key, 'from_checksum': digest(frm), 'to_checksum': digest(to)} for key, frm, to in pending],
            'controller_source': release['source_sha'],
            'grant_checksum': (grants[target - 1] if target else source_grant)['approval_checksum']}
    if worker_schema_check['checked_fields']:
        plan['worker_schema_check'] = worker_schema_check
    if controller_r1_solver_check is not None:
        plan['controller_r1_solver_check'] = controller_r1_solver_check
    if args.authorization is not None:
        plan['authorization_sha256'] = hashlib.sha256(args.authorization.encode('utf-8')).hexdigest()
    if any(key == 'trading:config' for key, _, _ in pending):
        step_packet = chain[max(start, target) - 1] if max(start, target) > 0 else None
        changed_path = ((step_packet or {}).get('manifest_update_required') or {}).get('changed_config_path')
        if changed_path:
            plan['manifest_update_required'] = manifest_update_notice(changed_path)
    stem = 'activation-' + plan['from'] + '-' + plan['to']
    if not args.execute:
        save(out, stem + '-dry-run.json', plan)
        print(json.dumps(plan))
        return

    endpoint = ('https://api.cloudflare.com/client/v4/accounts/' + os.environ['CF_ACCOUNT_ID']
                + '/storage/kv/namespaces/' + os.environ['CF_KV_NAMESPACE_ID'] + '/values/')

    def put(name, value, ttl=None):
        result = request(endpoint + quote(name, safe='') + ('?expiration_ttl=' + str(ttl) if ttl else ''),
            method='PUT', body=value, headers={'Authorization': 'Bearer ' + os.environ['CF_API_TOKEN']})
        if result['http_status'] != 200 or not result['body'].get('success'):
            raise RuntimeError('kv_write_failed:' + name)
        if not kv_readback_eventually(kv_get, name, value):
            raise RuntimeError('kv_readback_failed:' + name)

    at = datetime.now(timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')
    receipt = {'status': 'writing', 'started_at': at, **plan, 'raw_values_before': current, 'snapshot_id': None}
    save(out, stem + '-receipt.json', receipt)
    for key, frm, to in pending:
        if key == 'trading:config':
            # Keep the Worker snapshot index format with its JS canonical hashes.
            old_hash, new_hash = subprocess.run(['node', '-e', SNAPSHOT_HASH_JS], input=json.dumps([frm, to]),
                capture_output=True, text=True, check=True).stdout.split()
            snapshot_id = 'trading:config:snapshot:' + at + ':' + new_hash
            meta = {'source': 'operator_verified_l4_policy_' + plan['from'] + '_to_' + plan['to'],
                    'push_id': plan['grant_checksum'], 'prev_hash': old_hash, 'new_hash': new_hash}
            snapshot = {'config': to, 'meta': meta, 'pushed_at': at}
            index = kv_get('trading:config:snapshot_index')
            if index['http_status'] not in (200, 404):
                raise RuntimeError('snapshot_index_unreadable')
            entries = index['body'] if index['http_status'] == 200 else []
            put(snapshot_id, snapshot, 90 * 86400)
            put('trading:config:snapshot_index', [{'id': snapshot_id, 'pushed_at': at, 'source': meta['source'],
                'push_id': meta['push_id'], 'hash': new_hash, 'prev_hash': old_hash,
                'bytes': len(json.dumps(snapshot, ensure_ascii=False).encode('utf8'))}, *entries][:100])
            receipt['snapshot_id'] = snapshot_id
        if read(key) != frm:
            raise RuntimeError('production_config_changed_before_write:' + key)
        put(key, to)
        receipt.setdefault('written', []).append(key)
        save(out, stem + '-receipt.json', receipt)

    from services.active8_nav_adoption import current_execution_configuration
    from services.active8_paper_admission import runtime_configuration_identity, verify_active_approval
    sealed_after = sealed_plans(paper)
    if digest(sealed_before) != digest(sealed_after):
        raise RuntimeError('sealed_plans_changed_during_activation')
    # The Worker effective risk view may change only at the risk fields this step declares
    # (G0b): forward they show exactly the declared values; backward they are not compared (the
    # raw KV rollback is verified above); every other field is unchanged either way. The Worker
    # reads KV through its edge cache, so poll (about a minute, bounded) instead of reading once.
    post_risk_view = worker_risk_view_reader(lambda timeout: request(
        os.environ['STOCKVISION_WORKER_URL'].rstrip('/') + '/api/admin/risk-config',
        headers={'Authorization': 'Bearer ' + os.environ['STOCKVISION_AUTH_TOKEN']}, timeout=timeout),
        require_no_repair=(target > start or start == target))
    worker_after = verify_worker_risk_step(post_risk_view, risk_before, chain, start, target)
    raw_after_map = {k: read(k) for k in current}
    verify_risk_step_readbacks(chain, start, target, raw_after=raw_after_map['trading:risk_config'], worker_after=worker_after)
    expected = grants[target - 1]['configuration'] if target else source_config
    actual = current_execution_configuration()
    if digest(runtime_configuration_identity(actual)) != digest(runtime_configuration_identity(expected)):
        raise RuntimeError('runtime_configuration_not_expected_grant')
    selected = verify_active_approval(grants[0]['admission'])
    if selected['approval_checksum'] != plan['grant_checksum']:
        raise RuntimeError('production_bundle_grant_not_switched')
    receipt.update(status='config_written_readback_verified', completed_at=datetime.now(timezone.utc).isoformat(),
        selected_grant_checksum=selected['approval_checksum'], raw_values_after=raw_after_map,
        sealed_plans_written=0, sealed_plans_checksum_before_after=digest(sealed_before),
        worker_effective_risk_config_unchanged=True, real_order_writes=0, scope='paper')
    save(out, stem + '-receipt.json', receipt)
    summary = {k: receipt[k] for k in ('status', 'from', 'to', 'snapshot_id', 'selected_grant_checksum')}
    if 'manifest_update_required' in receipt:
        summary['manifest_update_required'] = receipt['manifest_update_required']
    print(json.dumps(summary))


if __name__ == '__main__':
    main()
