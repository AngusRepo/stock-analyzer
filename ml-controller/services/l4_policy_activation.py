"""L4 policy activations: pure transforms shared by the packets and the grant validator.

`l4-policy-activation-v2` moves owners v1 -> v2. Every economic value keeps its
v1 value except the S3 arm rule and the cost objective the activation names.
`l4-policy-constraints-change-v1` then changes named allocator constraints of a
v2 policy, e.g. the cost objective. `l4-policy-risk-change-v1` adds named absent
`trading:risk_config` fields (add-only, policy unchanged), e.g. C-1
position.minCorrelationOverlap, which the Worker reads from KV only. `l4-policy-opb-schema-change-v1`
replaces the OPB block of a v2 relative-arms (v2) policy with an explicit v3 selection block
(every v3 knob written out; constraints, artifact and the rest of the policy unchanged), or
the v3 block of a v3 policy with another one (e.g. D1b arm_reference_exposure_cap, 12/08; or
v3 -> v3 arms roster updates where existing arm ids keep their definitions).
`l4-policy-fees-change-v1` adds named absent `trading:config.fees` fields (add-only, policy and
risk_config unchanged), e.g. commissionDiscountFactor (Wei 12/2: L4 decides on the commission net
of the month-end rebate). `l4-policy-circuit-scales-change-v1` removes the retired
`trading:config.circuit.positionScales.lossStreak` once `circuit.lossGuard.scale` is the sole P5
owner and both values match (policy and risk_config unchanged).
`l4-policy-position-change-v1` adds named absent `trading:config.position` switches (add-only, boolean,
policy and risk_config unchanged), e.g. l4SecondWaitingDeadlineFill (board#644: the 13:20 second_waiting
limit fill; absent means off). `l4-policy-drawdown-halt-owner-move-v1` moves `trading:config.circuit.drawdownHalt` into
`trading:risk_config.portfolio.drawdownHalt` in one reviewed step (risk_config written first,
then trading:config; policy unchanged). `l4-policy-intraday-dead-fields-removal-v1` removes the
four retired `trading:config.intraday` fields (`rescoreExitThreshold`, `rescoreWarnThreshold`,
`rescoreDecaySensitivity`, `maxRescoreExitsPerDay`) left unread after board#821 while preserving
every other field (policy and risk_config unchanged). One release stages a chain of them as P1..Pn
grants; grant k names the chain prefix 1..k and the validator recomputes every
step from the source grant's configuration. Nothing accepts an arbitrary config.
"""
from copy import deepcopy
import math
from pathlib import Path
import re
import sys

from services.paired_nav_journal import digest

SCHEMA = 'l4-policy-activation-v2'
CHANGE_SCHEMA = 'l4-policy-constraints-change-v1'
RISK_SCHEMA = 'l4-policy-risk-change-v1'
RISK_NESTED_ADD_SCHEMA = 'l4-policy-risk-nested-add-v1'
RISK_RETIRED_REMOVE_SCHEMA = 'l4-policy-risk-retired-remove-v1'
RISK_VALUE_SCHEMA = 'l4-policy-risk-value-change-v1'
OPB_CHANGE_SCHEMA = 'l4-policy-opb-schema-change-v1'
FEES_SCHEMA = 'l4-policy-fees-change-v1'
POSITION_SCHEMA = 'l4-policy-position-change-v1'
ALLOCATION_REMOVAL_SCHEMA = 'l4-policy-allocation-owner-removal-v1'
CIRCUIT_SCALES_SCHEMA = 'l4-policy-circuit-scales-change-v1'
CIRCUIT_DEAD_FIELDS_SCHEMA = 'l4-policy-circuit-scales-change-v2'
INTRADAY_DEAD_FIELDS_SCHEMA = 'l4-policy-intraday-dead-fields-removal-v1'
ADAPTIVE_META_SCHEMA = 'l4-policy-adaptive-meta-change-v1'
DRAWDOWN_HALT_MOVE_SCHEMA = 'l4-policy-drawdown-halt-owner-move-v1'
SWING_ENTRY_SCHEMA = 'l4-policy-swing-entry-change-v1'
SWING_ENTRY_VALUE_SCHEMA = 'l4-policy-swing-entry-value-change-v1'
COVARIANCE_ESTIMATOR_SCHEMA = 'l4-policy-covariance-estimator-change-v1'
DELISTING_AUTO_SELL_SCHEMA = 'l4-policy-delisting-auto-sell-change-v1'
SCHEMAS = (SCHEMA, CHANGE_SCHEMA, RISK_SCHEMA, RISK_NESTED_ADD_SCHEMA, RISK_RETIRED_REMOVE_SCHEMA,
           RISK_VALUE_SCHEMA, OPB_CHANGE_SCHEMA, FEES_SCHEMA,
           ALLOCATION_REMOVAL_SCHEMA, CIRCUIT_SCALES_SCHEMA, CIRCUIT_DEAD_FIELDS_SCHEMA,
           INTRADAY_DEAD_FIELDS_SCHEMA,
           ADAPTIVE_META_SCHEMA, DRAWDOWN_HALT_MOVE_SCHEMA, POSITION_SCHEMA,
           SWING_ENTRY_SCHEMA, SWING_ENTRY_VALUE_SCHEMA,
           COVARIANCE_ESTIMATOR_SCHEMA, DELISTING_AUTO_SELL_SCHEMA)
# Card #1031 (follow-up to PR #1003 / Card #1024): sole allowed values for
# l4Distribution.sealedExecution.covariance_estimator. Rollback restores the prior policy
# (where absent stays absent) and never rewrites to pairwise_fallback_v1.
COVARIANCE_ESTIMATOR_VALUES = frozenset({'pairwise_fallback_v1', 'constant_correlation_lw_v1'})
# Card #1032 (follow-up to PR #996 / Card #1014): sole allowed sub-key of trading:config.delistingAutoSell.
DELISTING_AUTO_SELL_KEYS = frozenset({'enabled'})
# board#903 (follow-up to board#821): retired trading:config.intraday fields with no remaining reader;
# only these four keys may be removed (rescoreEnabled and rescoreCooldownMin stay untouched).
INTRADAY_DEAD_FIELDS = frozenset({
    'rescoreExitThreshold',
    'rescoreWarnThreshold',
    'rescoreDecaySensitivity',
    'maxRescoreExitsPerDay',
})
ADAPTIVE_META_ALLOWED_PATH = 'meta_layer.immutable_risk_boundaries'
# Retired trading:risk_config dotted paths eligible for deletion via l4-policy-risk-retired-remove-v1 (board#750 B1).
RISK_RETIRED_ALLOWED_FIELDS = frozenset({
    'portfolio.storedRiskV2.foreignNet5dTrigger',
})
# Pinned fallback copy of tools/risk_config_owned_fields.py (contract-tested against riskConfig.ts);
# in repo/Cloud Run runtimes, _protected_kv_owned_risk_fields() unions this with the live parsed TS/JS lists.
_PINNED_KV_OWNED_RISK_FIELDS = (
    'position.maxSingleNamePct',
    'position.minCorrelationOverlap',
    'portfolio.slotFloorCapByLevel',
    'portfolio.blackHaltsNewBuys',
    'portfolio.factorPacketPolicy',
    'portfolio.riskLevelThresholds',
    'portfolio.storedRiskV2',
    'portfolio.storedRiskV2.memberRules',
    'portfolio.regimeConfirmSessions',
    'portfolio.storedBlackRequiresFastConfirmation',
    'portfolio.drawdownHalt',
    'portfolio.regimeFamilyLevels',
    'portfolio.constructiveVolatile',
)
_RISK_PATH_SEGMENT_RE = re.compile(r'^[A-Za-z0-9_]+$')
# Whitelisted existing trading:risk_config fields a risk-value link may change (board#669 / #229).
# Ordered from least restrictive to most restrictive so post-change monotonicity is checked directly.
RISK_VALUE_EXPOSURE_LIGHTS = (
    'portfolio.greenTargetExposure',
    'portfolio.yellowTargetExposure',
    'portfolio.orangeTargetExposure',
    'portfolio.redTargetExposure',
    'portfolio.blackTargetExposure',
)
RISK_VALUE_ALLOWED_FIELDS = frozenset(RISK_VALUE_EXPOSURE_LIGHTS)
# trading:config.fees fields a fees link may add: decision inputs only. The charged rates
# (commission, tax, dayTradeTax, minCommission) are never moved by a policy step.
FEES_FIELDS = frozenset({'commissionDiscountFactor'})
# board#249 Part B/C: trading:config.position.swingEntry fields a swing-entry link may add (add-only).
SWING_ENTRY_FIELDS = frozenset({
    'orWindowMinutes',
    'rsThreshold',
    'atrMultiplier',
    'firstSignalStart',
    'orTouchToleranceTicks',
    'rsBetaAdjusted',
    'backfillCutoff',
    'signalRecheckMaxRetries',
    'signalRecheckMaxWaitMs',
})
SWING_ENTRY_DEFAULTS = {
    'orWindowMinutes': 15,
    'rsThreshold': 0,
    'atrMultiplier': 1.5,
    'firstSignalStart': '09:20',
    'orTouchToleranceTicks': 0,
    'rsBetaAdjusted': False,
    'backfillCutoff': None,
    'signalRecheckMaxRetries': 1,
    'signalRecheckMaxWaitMs': 2000,
}
# trading:config.position switches a position link may add. Each is optional in the Worker, absent means
# off (tradingConfig.ts l4SecondWaitingDeadlineFillEnabled), and only a real boolean passes its validator.
POSITION_BOOL_FIELDS = frozenset({'l4SecondWaitingDeadlineFill'})
# board#802 B: one whole block, all three knobs written out. Ranges mirror tradingConfig.ts
# L4_UNFILLABLE_FEEDBACK_BOUNDS; the Worker degrades a bad field silently, so a link refuses it here.
UNFILLABLE_FEEDBACK_BOUNDS = {'consecutiveSessions': (1, 5), 'blockSessions': (1, 10)}
# board#816 F3: trading:config.position.executionQuoteMaxAgeMs ranges mirror tradingConfig.ts
# EXECUTION_QUOTE_MAX_AGE_MS_BOUNDS and config/kv/manifest.json.
EXECUTION_QUOTE_MAX_AGE_REQUIRED_KEYS = frozenset({'book', 'l5Board', 'l5OddLot', 'signal'})
EXECUTION_QUOTE_MAX_AGE_BOUNDS = {
    'book': (500, 10_000),
    'l5Board': (500, 30_000),
    'l5OddLot': (500, 1_800_000),
    'signal': (5_000, 180_000),
    'oddLotConnectionAlive': (5_000, 300_000),
    'oddLotStaleBoardPriceMaxTicks': (1, 20),
}
POSITION_FIELDS = POSITION_BOOL_FIELDS | {'l4UnfillableFeedback', 'executionQuoteMaxAgeMs'}
# alphaFramework.allocation copies of the allocator knobs that policy v2 owns in l4Distribution.constraints
# (NEW-H1f). Only these aliases are removable; allocation.{controller,opbArmPrior} are runtime-owned (E-7).
V2_OWNED_ALLOCATION_ALIASES = {'alpha_strength': ('alphaStrength', 'alpha_strength'),
    'risk_aversion': ('riskAversion', 'risk_aversion'), 'turnover_penalty': ('turnoverPenalty', 'turnover_penalty'),
    'l2_penalty': ('l2Penalty', 'l2_penalty')}
# The allocator's history window stays with the v2 activation (it must match the capture).
FIXED_CONSTRAINTS = frozenset({'return_history_lookback_sessions'})
# Worker legacy constants the circuit layers use until circuit.positionScales
# exists (p3MarketRisk/p4Breadth `* 0.5`, momentumZone ZONE_MULTIPLIER,
# p5Losses P5_LOSS_POSITION_SCALE). tests/test_l4_policy_activation.py pins them.
LEGACY_SEVERE_HIGH_VOL_SCALE = 0.5
LEGACY_MOMENTUM_ZONE_SCALE = {'RED': 0.3, 'YELLOW': 0.7}
LEGACY_LOSS_STREAK_SCALE = 0.5
RISK_SECTIONS = ('system', 'portfolio', 'position', 'order')
LIVE_FLAGS = ('LIVE_EXECUTION_CLIENT_ENABLED', 'LIVE_EXECUTION_SUBMIT_GUARD_ENABLED')
_ABSENT = object()


def _fail(reason):
    return ValueError('l4_policy_activation_invalid:' + reason)


def circuit_position_scales(circuit):
    """Relative scales whose products reproduce today's absolute circuit caps exactly."""
    base, reduced = circuit.get('maxPositionPct'), circuit.get('highVolReducedPosPct')
    if not all(type(v) in (int, float) for v in (base, reduced)) or not 0 < reduced <= base:
        raise _fail('circuit_caps')
    scales = {'highVol': reduced / base, 'severeHighVol': LEGACY_SEVERE_HIGH_VOL_SCALE,
              'momentumZone': dict(LEGACY_MOMENTUM_ZONE_SCALE), 'lossStreak': LEGACY_LOSS_STREAK_SCALE}
    # p3/p4 orange and red/severe caps must stay bit-identical.
    if (base * scales['highVol'] != reduced
            or base * scales['highVol'] * scales['severeHighVol'] != reduced * LEGACY_SEVERE_HIGH_VOL_SCALE):
        raise _fail('circuit_scale_not_exact')
    return scales


def missing_risk_fields(risk, defaults):
    """Worker defaults for the fields raw `trading:risk_config` lacks, as {'section.key': value}."""
    filled = {}
    for section in RISK_SECTIONS:
        current = risk.get(section, {})
        if not isinstance(current, dict) or not isinstance(defaults.get(section), dict):
            raise _fail('risk_section:' + section)
        filled.update({section + '.' + key: deepcopy(value)
                       for key, value in defaults[section].items() if key not in current})
    return filled


def apply_risk_fields(risk, filled):
    """Add absent fields only; a present value never moves."""
    result = deepcopy(risk)
    for path, value in filled.items():
        section, _, key = path.partition('.')
        if section not in RISK_SECTIONS or not key or '.' in key:
            raise _fail('risk_path:' + path)
        target = result.setdefault(section, {})
        if not isinstance(target, dict) or key in target:
            raise _fail('risk_field_present:' + path)
        target[key] = deepcopy(value)
    return result


def _parse_risk_dotted_path(path, *, error_prefix):
    """Parse a trading:risk_config dotted path of depth >= 2; reject empty or invalid segments."""
    if not isinstance(path, str):
        raise _fail(error_prefix + ':' + str(path))
    parts = path.split('.')
    if len(parts) < 2 or parts[0] not in RISK_SECTIONS or any(not _RISK_PATH_SEGMENT_RE.match(seg) for seg in parts[1:]):
        raise _fail(error_prefix + ':' + path)
    return tuple(parts)


def _protected_kv_owned_risk_fields():
    """Live KV-owned trading:risk_config paths that retired-field deletion must never remove (board#736/#750).

    Reads tools/risk_config_owned_fields.py (parsed from worker/src/lib/riskConfig.ts) when the repo source is
    present, or compiled worker-dist/src/lib/riskConfig.js in Cloud Run, unioned with _PINNED_KV_OWNED_RISK_FIELDS
    so Modal and container runtimes remain fail-closed too.
    """
    protected = set(_PINNED_KV_OWNED_RISK_FIELDS)
    repo_root = Path(__file__).resolve().parents[2]
    ts_source = repo_root / 'worker' / 'src' / 'lib' / 'riskConfig.ts'
    if ts_source.is_file():
        tools_dir = str(repo_root / 'tools')
        if tools_dir not in sys.path:
            sys.path.insert(0, tools_dir)
        from risk_config_owned_fields import kv_owned_fields
        protected.update(kv_owned_fields(ts_source))
        return frozenset(protected)
    for js_candidate in (repo_root / 'worker-dist' / 'src' / 'lib' / 'riskConfig.js',
                         Path('/app/worker-dist/src/lib/riskConfig.js')):
        if js_candidate.is_file():
            text = js_candidate.read_text(encoding='utf-8')
            for section, name in (('position', 'KV_OWNED_POSITION_FIELDS'), ('portfolio', 'KV_OWNED_PORTFOLIO_FIELDS')):
                match = re.search(r'(?:exports\.)?' + name + r'\s*=\s*\[(.*?)\]', text, re.S)
                if match:
                    protected.update(section + '.' + item for item in re.findall(r"['\"]([A-Za-z0-9_.]+)['\"]", match.group(1)))
            break
    return frozenset(protected)


def _get_nested_risk_path(obj, parts):
    current = obj
    for seg in parts:
        if not isinstance(current, dict) or seg not in current:
            return False, None
        current = current[seg]
    return True, current


def apply_risk_nested_fields(risk, filled):
    """Add absent nested trading:risk_config fields (depth >= 2); every parent must exist as a dict and
    no existing leaf may ever be overwritten (board#750 B1)."""
    if not isinstance(risk, dict):
        raise _fail('risk_nested_source_invalid')
    if not isinstance(filled, dict) or not filled:
        raise _fail('risk_nested_fields')
    parsed = [(path, _parse_risk_dotted_path(path, error_prefix='risk_nested_path'), value)
              for path, value in filled.items()]
    paths = [path for path, _, _ in parsed]
    for i, p1 in enumerate(paths):
        for p2 in paths[i + 1:]:
            if p2.startswith(p1 + '.') or p1.startswith(p2 + '.'):
                raise _fail('risk_nested_path_conflict:' + p1 + ':' + p2)
    result = deepcopy(risk)
    for path, parts, value in parsed:
        parent = result
        for seg in parts[:-1]:
            if not isinstance(parent, dict) or seg not in parent or not isinstance(parent[seg], dict):
                raise _fail('risk_nested_parent_invalid:' + path)
            parent = parent[seg]
        leaf = parts[-1]
        if leaf in parent:
            raise _fail('risk_nested_field_present:' + path)
        parent[leaf] = deepcopy(value)
    return result


def verify_risk_nested_add_readback(before_risk, expected_risk, readback_risk, added_fields):
    """Readback verification for l4-policy-risk-nested-add-v1: exact digest, every nested leaf matches,
    and every sibling / untouched key from before_risk is preserved verbatim."""
    if not isinstance(readback_risk, dict) or digest(readback_risk) != digest(expected_risk):
        raise _fail('risk_nested_add_readback_digest_mismatch')
    stripped = deepcopy(readback_risk)
    for path, expected_value in added_fields.items():
        parts = _parse_risk_dotted_path(path, error_prefix='risk_nested_path')
        present, actual_value = _get_nested_risk_path(readback_risk, parts)
        if not present or actual_value != expected_value:
            raise _fail('risk_nested_add_readback_value_mismatch:' + path)
        parent = stripped
        for seg in parts[:-1]:
            parent = parent[seg]
        del parent[parts[-1]]
    if digest(stripped) != digest(before_risk):
        raise _fail('risk_nested_add_readback_siblings_changed')


def apply_risk_retired_removals(risk, removed_paths):
    """Delete explicitly retired trading:risk_config leaf fields only (board#750 B1).

    Refuses any live KV-owned field (or ancestor of one), any non-retired field, missing/non-dict parent,
    or absent leaf. Sibling keys stay untouched.
    """
    if not isinstance(risk, dict):
        raise _fail('risk_retired_source_invalid')
    if (not isinstance(removed_paths, (list, tuple)) or not removed_paths
            or not all(isinstance(p, str) for p in removed_paths)
            or len(set(removed_paths)) != len(removed_paths)):
        raise _fail('risk_retired_paths')
    owned = _protected_kv_owned_risk_fields()
    result = deepcopy(risk)
    for path in removed_paths:
        parts = _parse_risk_dotted_path(path, error_prefix='risk_retired_path')
        if path in owned or any(o.startswith(path + '.') for o in owned):
            raise _fail('risk_retired_field_is_kv_owned:' + path)
        if path not in RISK_RETIRED_ALLOWED_FIELDS:
            raise _fail('risk_retired_field_not_allowed:' + path)
        parent = result
        for seg in parts[:-1]:
            if not isinstance(parent, dict) or seg not in parent or not isinstance(parent[seg], dict):
                raise _fail('risk_retired_parent_invalid:' + path)
            parent = parent[seg]
        leaf = parts[-1]
        if leaf not in parent:
            raise _fail('risk_retired_field_missing:' + path)
        del parent[leaf]
    return result


def verify_risk_retired_remove_readback(before_risk, expected_risk, readback_risk, removed_paths):
    """Readback verification for l4-policy-risk-retired-remove-v1: exact digest, every retired leaf is
    absent while its parent remains a dict, sibling keys are intact, and no live KV-owned field was lost."""
    if not isinstance(readback_risk, dict) or digest(readback_risk) != digest(expected_risk):
        raise _fail('risk_retired_remove_readback_digest_mismatch')
    expected_from_before = deepcopy(before_risk)
    for path in removed_paths:
        parts = _parse_risk_dotted_path(path, error_prefix='risk_retired_path')
        parent_present, parent_obj = _get_nested_risk_path(readback_risk, parts[:-1])
        if not parent_present or not isinstance(parent_obj, dict) or parts[-1] in parent_obj:
            raise _fail('risk_retired_remove_readback_still_present:' + path)
        before_parent = expected_from_before
        for seg in parts[:-1]:
            if not isinstance(before_parent, dict) or seg not in before_parent or not isinstance(before_parent[seg], dict):
                raise _fail('risk_retired_remove_readback_siblings_changed')
            before_parent = before_parent[seg]
        if parts[-1] not in before_parent:
            raise _fail('risk_retired_remove_readback_siblings_changed')
        del before_parent[parts[-1]]
    if digest(expected_from_before) != digest(readback_risk):
        raise _fail('risk_retired_remove_readback_siblings_changed')
    for owned_path in _protected_kv_owned_risk_fields():
        owned_parts = tuple(owned_path.split('.'))
        had_before, val_before = _get_nested_risk_path(before_risk, owned_parts)
        if had_before and val_before is not None:
            has_after, val_after = _get_nested_risk_path(readback_risk, owned_parts)
            if not has_after or val_after is None:
                raise _fail('risk_retired_remove_readback_kv_owned_lost:' + owned_path)


def next_trading_config(config, *, l4, scales):
    """Apply the owner moves to either the raw KV or the Worker-merged view."""
    result = deepcopy(config)
    # Raw KV must carry the name cap itself: the Worker no longer defaults it.
    position, circuit = result.get('position'), result.setdefault('circuit', {})
    if not isinstance(position, dict) or 'maxPctOfPortfolio' not in position:
        raise _fail('position_name_cap_missing')
    if not isinstance(circuit, dict) or 'positionScales' in circuit:
        raise _fail('circuit_scales_present')
    del position['maxPctOfPortfolio']
    circuit['positionScales'] = deepcopy(scales)
    result['l4Distribution'] = deepcopy(l4)
    return result


def expected_activation(trading_config, risk_config, *, lookback, filled, cost_objective):
    """Recompute the only accepted next (trading_config, risk_config, l4, scales)."""
    from services.l4_allocation_contract import policy_v2_from_v1
    old = trading_config.get('l4Distribution')
    if not isinstance(old, dict) or old.get('scope') != 'paper' or old.get('policy_schema') is not None:
        raise _fail('source_policy')
    l4 = policy_v2_from_v1(old, lookback=lookback, cost_objective=cost_objective)
    scales = circuit_position_scales(trading_config['circuit'])
    risk = apply_risk_fields(risk_config, filled)
    # risk_config.position.maxSingleNamePct becomes the only single-name owner.
    if risk.get('position', {}).get('maxSingleNamePct') != trading_config['position'].get('maxPctOfPortfolio'):
        raise _fail('single_name_owner_disagrees')
    return next_trading_config(trading_config, l4=l4, scales=scales), risk, l4, scales


def next_constraints_policy(l4, changes):
    """The v2 policy with only the named allocator constraints changed; identity recomputed."""
    from services.l4_distribution_runtime import distribution_policy_identity
    from services.l4_opb_selection import ALLOCATOR_KEYS, is_v2, validate_constraints
    if not is_v2(l4) or l4.get('scope') != 'paper':
        raise _fail('change_source_not_v2')
    if not isinstance(changes, dict) or not changes or set(changes) - (ALLOCATOR_KEYS - FIXED_CONSTRAINTS):
        raise _fail('change_keys')
    policy = deepcopy(l4)
    for key, value in changes.items():
        if policy['constraints'].get(key, _ABSENT) == value:
            raise _fail('change_noop:' + key)
        policy['constraints'][key] = deepcopy(value)
    validate_constraints(policy['constraints'])
    policy['opb']['approved_policy_identity'] = distribution_policy_identity(policy, policy['artifact']['l3_identity'])
    return policy


def opb_v3_migration(l4):
    """The v2 -> v3 record, in the shape of the v1 -> v2 one: which v2 policy it replaced and how.

    v3 arms no longer scale the risk envelope; each overrides the allocator's selection.
    The replaced v2 arms and the v2 block's own migration record are kept whole. The
    source identity is the one the v2 policy hashes to (recomputed, as the runtime does
    before it plans); a stored identity that does not match fails closed.
    """
    from services.l4_distribution_runtime import distribution_policy_identity
    source_opb = l4['opb']
    identity = source_opb.get('approved_policy_identity')
    if (not isinstance(identity, str)
            or identity != distribution_policy_identity(l4, l4['artifact']['l3_identity'])):
        raise _fail('opb_change_source_identity')
    return {'source_policy_identity': identity, 'arm_semantic': 'allocator_selection_override',
        'replaced_v2_arms': deepcopy(source_opb.get('arms')), 'v2_migration': deepcopy(source_opb.get('migration'))}


# v3 knobs whose absence is a switch, not a default (absent arm_reference_exposure_cap: no D1b).
OPB_V3_OPTIONAL_KEYS = frozenset({'arm_reference_exposure_cap'})
# v3 knobs a v3 -> v3 OPB link may change without starting a new schema migration.
OPB_V3_MUTABLE_KEYS = OPB_V3_OPTIONAL_KEYS | {'arms'}


def next_opb_policy(l4, opb):
    """The v2 (or v3) policy with its OPB block replaced by the v3 block `opb`; identity recomputed.

    `opb` must write out every v3 knob (no code default stands in, the market proxy
    included; OPB_V3_OPTIONAL_KEYS only when used). `migration` and `approved_policy_identity`
    are derived, never supplied: from a v2 source the migration record comes from the v2
    block (`opb_v3_migration`). A v3 source is no second schema change: one link changes
    either OPB_V3_OPTIONAL_KEYS or `arms`, never both (each step has one concern and one
    rollback/readback contract). An `arms` link keeps context_identity identical, retains at
    least one challenger arm besides `base`, forbids redefining a surviving arm id or
    renaming a surviving definition, and rejects canonical no-ops (including reorder-only).
    Every other knob stays byte-identical (`digest`) to the source, and the source keeps its
    migration record after its stored identity is checked. Everything outside the OPB block
    stays as it is.
    """
    from services.l4_distribution_runtime import distribution_policy_identity
    from services.l4_opb_selection import (OPB_SCHEMA, OPB_SCHEMA_V3, V3_CONFIG_KEYS, context_identity, is_v2,
                                           validate_arms, validate_constraints)
    source_schema = (l4.get('opb') or {}).get('schema_version') if isinstance(l4, dict) else None
    if (not is_v2(l4) or l4.get('scope') != 'paper' or not isinstance(l4.get('opb'), dict)
            or source_schema not in (OPB_SCHEMA, OPB_SCHEMA_V3)):
        raise _fail('opb_change_source_not_v2')
    if not isinstance(opb, dict) or opb.get('schema_version') != OPB_SCHEMA_V3:
        raise _fail('opb_change_target_not_v3')
    allowed = V3_CONFIG_KEYS - {'approved_policy_identity', 'migration'}
    required = allowed - OPB_V3_OPTIONAL_KEYS
    if set(opb) - allowed:
        raise _fail('opb_change_unknown_or_derived_field')
    if required - set(opb):
        raise _fail('opb_change_field_missing:' + ','.join(sorted(required - set(opb))))
    if type(opb['enabled']) is not bool:
        raise _fail('opb_change_enabled')
    if not isinstance(opb.get('arms'), list) or not all(isinstance(arm, dict) for arm in opb['arms']):
        raise _fail('opb_change_arms_invalid')
    policy = deepcopy(l4)
    optional_changed = False
    arms_bytes_changed = False
    if source_schema == OPB_SCHEMA_V3:
        derived = {'approved_policy_identity', 'migration'}
        kept_source = {k: v for k, v in l4['opb'].items() if k not in derived | OPB_V3_MUTABLE_KEYS}
        kept_target = {k: v for k, v in opb.items() if k not in OPB_V3_MUTABLE_KEYS}
        if digest(kept_target) != digest(kept_source):
            raise _fail('opb_change_v3_source_changes_only_optional_fields')
        opt_source = {k: l4['opb'][k] for k in OPB_V3_OPTIONAL_KEYS if k in l4['opb']}
        opt_target = {k: opb[k] for k in OPB_V3_OPTIONAL_KEYS if k in opb}
        optional_changed = digest(opt_target) != digest(opt_source)
        arms_bytes_changed = digest(opb['arms']) != digest(l4['opb']['arms'])
        if arms_bytes_changed and optional_changed:
            raise _fail('opb_change_v3_arms_and_optional_combined')
        identity = l4['opb'].get('approved_policy_identity')
        if (not isinstance(identity, str)
                or identity != distribution_policy_identity(l4, l4['artifact']['l3_identity'])):
            raise _fail('opb_change_source_identity')
        migration = deepcopy(l4['opb'].get('migration'))
    else:
        migration = opb_v3_migration(l4)
    policy['opb'] = {**deepcopy(opb), 'migration': migration}
    validate_constraints(policy['constraints'])
    target_arms = validate_arms(policy)          # v3: validate_v3_config, then every arm
    if source_schema == OPB_SCHEMA_V3:
        source_arms = validate_arms(l4)
        source_pairs = {(arm_id, def_digest) for arm_id, _, def_digest in source_arms}
        target_pairs = {(arm_id, def_digest) for arm_id, _, def_digest in target_arms}
        arms_changed = target_pairs != source_pairs
        if not arms_changed and not optional_changed:
            raise _fail('opb_change_v3_source_changes_only_optional_fields')
        if arms_changed:
            if len(target_arms) < 2:
                raise _fail('opb_change_v3_challenger_required')
            source_by_id = {arm_id: def_digest for arm_id, _, def_digest in source_arms}
            source_by_digest = {def_digest: arm_id for arm_id, _, def_digest in source_arms}
            for arm_id, _, def_digest in target_arms:
                if arm_id in source_by_id and source_by_id[arm_id] != def_digest:
                    raise _fail('opb_change_v3_arm_redefined:' + arm_id)
                if def_digest in source_by_digest and source_by_digest[def_digest] != arm_id:
                    raise _fail('opb_change_v3_arm_renamed:' + source_by_digest[def_digest] + '->' + arm_id)
            if (context_identity(policy, policy['artifact']['l3_identity'])
                    != context_identity(l4, l4['artifact']['l3_identity'])):
                raise _fail('opb_change_v3_arms_moved_context')
    policy['opb']['approved_policy_identity'] = distribution_policy_identity(policy, policy['artifact']['l3_identity'])
    return policy


def next_allocation_config(trading_config):
    """trading:config without the allocation copies of v2-owned knobs; the v2 policy keeps every owner value."""
    from services.l4_opb_selection import is_v2, validate_constraints
    l4 = trading_config.get('l4Distribution')
    if not is_v2(l4) or l4.get('scope') != 'paper':
        raise _fail('allocation_removal_source_not_v2')
    constraints = validate_constraints(l4['constraints'])
    if set(V2_OWNED_ALLOCATION_ALIASES) - set(constraints):
        raise _fail('allocation_removal_owner_missing')
    allocation = (trading_config.get('alphaFramework') or {}).get('allocation')
    if not isinstance(allocation, dict):
        raise _fail('allocation_removal_source')
    removed = sorted(alias for aliases in V2_OWNED_ALLOCATION_ALIASES.values() for alias in aliases if alias in allocation)
    if not removed:
        raise _fail('allocation_removal_nothing_to_remove')
    config = deepcopy(trading_config)
    for alias in removed:
        del config['alphaFramework']['allocation'][alias]
    return config, removed


def allocation_removal_document(trading_config, *, engineering_receipt_checksum, source_reference):
    config, removed = next_allocation_config(trading_config)
    if not engineering_receipt_checksum or not source_reference:
        raise _fail('review_reference')
    l4 = trading_config['l4Distribution']
    activation = {'schema_version': ALLOCATION_REMOVAL_SCHEMA, 'scope': 'paper', 'maturity_transfer': False,
        'account_reset': False, 'removed_allocation_keys': removed,
        'previous_policy_checksum': digest(l4), 'next_policy_checksum': digest(l4),
        'next_policy_identity': l4['opb']['approved_policy_identity'],
        'engineering_receipt_checksum': engineering_receipt_checksum, 'source_reference': source_reference}
    return activation, config


def opb_change_document(trading_config, *, opb, engineering_receipt_checksum, source_reference):
    old = trading_config.get('l4Distribution')
    l4 = next_opb_policy(old, opb)
    if not engineering_receipt_checksum or not source_reference:
        raise _fail('review_reference')
    activation = {'schema_version': OPB_CHANGE_SCHEMA, 'scope': 'paper', 'maturity_transfer': False,
        'account_reset': False, 'opb': deepcopy(opb),
        'previous_policy_checksum': digest(old), 'next_policy_checksum': digest(l4),
        'next_policy_identity': l4['opb']['approved_policy_identity'],
        'engineering_receipt_checksum': engineering_receipt_checksum, 'source_reference': source_reference}
    return activation, {**deepcopy(trading_config), 'l4Distribution': l4}


FORMAL_POSITION_FIELDS = frozenset({'maxPerSector', 'maxSingleNamePct', 'correlationThreshold',
                                    'correlationWindow', 'minCorrelationOverlap'})


def validate_added_risk_ranges(risk, fields):
    """A risk-only link that adds a formal position field must leave a position the replay and
    the Worker accept (FormalPositionRiskParams: e.g. 3 <= minCorrelationOverlap <= correlationWindow)."""
    if not any(path.partition('.')[0] == 'position' and path.partition('.')[2] in FORMAL_POSITION_FIELDS
               for path in fields):
        return
    from services.backtest_engine import FormalPositionRiskParams
    try:
        FormalPositionRiskParams.from_config(risk.get('position'))
    except (TypeError, ValueError) as exc:
        raise _fail('risk_position_range:' + str(exc)) from exc


def risk_change_document(trading_config, risk_config, *, risk_fields, engineering_receipt_checksum,
                         source_reference):
    """Risk-only activation: add absent risk_config fields; trading_config and its policy stay."""
    if not isinstance(risk_fields, dict) or not risk_fields:
        raise _fail('risk_fields')
    l4 = trading_config.get('l4Distribution')
    if not isinstance(l4, dict) or l4.get('scope') != 'paper':
        raise _fail('risk_change_source_policy')
    risk = apply_risk_fields(risk_config, risk_fields)
    validate_added_risk_ranges(risk, risk_fields)
    if not engineering_receipt_checksum or not source_reference:
        raise _fail('review_reference')
    activation = {'schema_version': RISK_SCHEMA, 'scope': 'paper', 'maturity_transfer': False,
        'account_reset': False, 'risk_config_added_fields': deepcopy(risk_fields),
        'previous_policy_checksum': digest(l4), 'next_policy_checksum': digest(l4),
        'next_policy_identity': (l4.get('opb') or {}).get('approved_policy_identity'),
        'previous_risk_config_checksum': digest(risk_config), 'next_risk_config_checksum': digest(risk),
        'engineering_receipt_checksum': engineering_receipt_checksum, 'source_reference': source_reference}
    return activation, risk


def risk_nested_add_document(trading_config, risk_config, *, risk_fields, engineering_receipt_checksum,
                             source_reference):
    """Nested risk add-missing link (board#750 B1): add absent dotted risk_config fields (depth >= 2)
    without overwriting existing keys; trading_config and its policy stay."""
    l4 = trading_config.get('l4Distribution')
    if not isinstance(l4, dict) or l4.get('scope') != 'paper':
        raise _fail('risk_nested_add_source_policy')
    risk = apply_risk_nested_fields(risk_config, risk_fields)
    validate_added_risk_ranges(risk, risk_fields)
    if not engineering_receipt_checksum or not source_reference:
        raise _fail('review_reference')
    activation = {'schema_version': RISK_NESTED_ADD_SCHEMA, 'scope': 'paper', 'maturity_transfer': False,
        'account_reset': False, 'risk_config_added_fields': deepcopy(risk_fields),
        'previous_policy_checksum': digest(l4), 'next_policy_checksum': digest(l4),
        'next_policy_identity': (l4.get('opb') or {}).get('approved_policy_identity'),
        'previous_risk_config_checksum': digest(risk_config), 'next_risk_config_checksum': digest(risk),
        'engineering_receipt_checksum': engineering_receipt_checksum, 'source_reference': source_reference}
    return activation, risk


def risk_retired_remove_document(trading_config, risk_config, *, removed_paths, engineering_receipt_checksum,
                                 source_reference):
    """Retired risk field removal link (board#750 B1): delete retired trading:risk_config leaf fields
    (never live KV-owned fields); trading_config and its policy stay."""
    l4 = trading_config.get('l4Distribution')
    if not isinstance(l4, dict) or l4.get('scope') != 'paper':
        raise _fail('risk_retired_remove_source_policy')
    if (not isinstance(removed_paths, (list, tuple)) or not removed_paths
            or not all(isinstance(p, str) for p in removed_paths)
            or len(set(removed_paths)) != len(removed_paths)):
        raise _fail('risk_retired_paths')
    normalized_paths = sorted(removed_paths)
    risk = apply_risk_retired_removals(risk_config, normalized_paths)
    if not engineering_receipt_checksum or not source_reference:
        raise _fail('review_reference')
    activation = {'schema_version': RISK_RETIRED_REMOVE_SCHEMA, 'scope': 'paper', 'maturity_transfer': False,
        'account_reset': False, 'removed_risk_paths': normalized_paths,
        'previous_policy_checksum': digest(l4), 'next_policy_checksum': digest(l4),
        'next_policy_identity': (l4.get('opb') or {}).get('approved_policy_identity'),
        'previous_risk_config_checksum': digest(risk_config), 'next_risk_config_checksum': digest(risk),
        'engineering_receipt_checksum': engineering_receipt_checksum, 'source_reference': source_reference}
    return activation, risk


def _is_finite_number(value):
    return type(value) in (int, float) and math.isfinite(value)


def apply_risk_value_changes(risk, risk_changes):
    """Update existing whitelisted numeric trading:risk_config fields with strict from/range/monotonicity checks."""
    if not isinstance(risk_changes, dict) or not risk_changes:
        raise _fail('risk_value_changes')
    result = deepcopy(risk)
    for path, spec in risk_changes.items():
        if not isinstance(path, str) or path not in RISK_VALUE_ALLOWED_FIELDS:
            raise _fail('risk_value_field_not_allowed:' + str(path))
        if not isinstance(spec, dict) or set(spec) != {'from', 'to'}:
            raise _fail('risk_value_spec:' + path)
        frm, to = spec['from'], spec['to']
        if not _is_finite_number(frm):
            raise _fail('risk_value_from_invalid:' + path)
        if not _is_finite_number(to) or not (0 <= to <= 1):
            raise _fail('risk_value_range:' + path)
        if to == frm:
            raise _fail('risk_value_noop:' + path)
        section, _, key = path.partition('.')
        target = result.get(section)
        if not isinstance(target, dict) or key not in target:
            raise _fail('risk_value_field_missing:' + path)
        current = target[key]
        if not _is_finite_number(current) or current != frm:
            raise _fail('risk_value_from_mismatch:' + path)
        target[key] = to
    portfolio = result.get('portfolio')
    if not isinstance(portfolio, dict):
        raise _fail('risk_value_lights_incomplete')
    lights = []
    for path in RISK_VALUE_EXPOSURE_LIGHTS:
        key = path.partition('.')[2]
        val = portfolio.get(key, _ABSENT)
        if val is _ABSENT or not _is_finite_number(val) or not (0 <= val <= 1):
            raise _fail('risk_value_lights_incomplete:' + path)
        lights.append(val)
    if any(lights[i] < lights[i + 1] for i in range(len(lights) - 1)):
        raise _fail('risk_value_monotonicity')
    return result


def risk_value_change_document(trading_config, risk_config, *, risk_changes, engineering_receipt_checksum,
                               source_reference):
    """Risk value-change activation: update whitelisted existing risk_config fields; trading_config and policy stay."""
    l4 = trading_config.get('l4Distribution')
    if not isinstance(l4, dict) or l4.get('scope') != 'paper':
        raise _fail('risk_value_change_source_policy')
    risk = apply_risk_value_changes(risk_config, risk_changes)
    if not engineering_receipt_checksum or not source_reference:
        raise _fail('review_reference')
    activation = {'schema_version': RISK_VALUE_SCHEMA, 'scope': 'paper', 'maturity_transfer': False,
        'account_reset': False, 'risk_config_changed_fields': deepcopy(risk_changes),
        'previous_policy_checksum': digest(l4), 'next_policy_checksum': digest(l4),
        'next_policy_identity': (l4.get('opb') or {}).get('approved_policy_identity'),
        'previous_risk_config_checksum': digest(risk_config), 'next_risk_config_checksum': digest(risk),
        'engineering_receipt_checksum': engineering_receipt_checksum, 'source_reference': source_reference}
    return activation, risk


def validate_fees_fields(fields):
    """{key: value} a fees link adds: known keys only; commissionDiscountFactor a number in (0, 1]
    (the Worker validateTradingConfig domain) and equal to strategy_ab.FEE_TERMS['discount_factor'].
    The monthly OOF gate and the A/B rebate terms take the discount from FEE_TERMS, so the decision
    factor stays on that one value; checked on prepare, grant validation and activation alike."""
    from services.strategy_ab import FEE_TERMS
    if not isinstance(fields, dict) or not fields or set(fields) - FEES_FIELDS:
        raise _fail('fees_fields')
    if 'commissionDiscountFactor' in fields:
        factor = fields['commissionDiscountFactor']
        if not (type(factor) in (int, float) and math.isfinite(factor) and 0 < factor <= 1):
            raise _fail('fees_commission_discount_factor_range')
        if factor != FEE_TERMS['discount_factor']:
            raise _fail('fees_discount_not_fee_terms')
    return fields


def apply_fees_fields(config, fields):
    """Add absent trading:config.fees fields to the raw KV or the merged view; a present value never moves."""
    validate_fees_fields(fields)
    result = deepcopy(config)
    fees = result.setdefault('fees', {})
    if not isinstance(fees, dict):
        raise _fail('fees_section')
    for key, value in fields.items():
        if key in fees:
            raise _fail('fees_field_present:' + key)
        fees[key] = deepcopy(value)
    return result


def fees_change_document(trading_config, *, fees_fields, engineering_receipt_checksum, source_reference):
    """Fees link: add absent trading:config.fees fields; the policy and risk_config stay."""
    l4 = trading_config.get('l4Distribution')
    if not isinstance(l4, dict) or l4.get('scope') != 'paper':
        raise _fail('fees_change_source_policy')
    config = apply_fees_fields(trading_config, fees_fields)
    if not engineering_receipt_checksum or not source_reference:
        raise _fail('review_reference')
    activation = {'schema_version': FEES_SCHEMA, 'scope': 'paper', 'maturity_transfer': False,
        'account_reset': False, 'fees_added_fields': deepcopy(fees_fields),
        'previous_policy_checksum': digest(l4), 'next_policy_checksum': digest(l4),
        'next_policy_identity': (l4.get('opb') or {}).get('approved_policy_identity'),
        'previous_fees_checksum': digest(trading_config.get('fees')), 'next_fees_checksum': digest(config['fees']),
        'engineering_receipt_checksum': engineering_receipt_checksum, 'source_reference': source_reference}
    return activation, config


def _parse_tw_session_offset_minutes(hhmm):
    if type(hhmm) is not str or len(hhmm) != 5 or hhmm[2] != ':' or not (hhmm[:2].isdigit() and hhmm[3:].isdigit()):
        return None
    h, m = int(hhmm[:2]), int(hhmm[3:])
    if not (0 <= h <= 23 and 0 <= m <= 59):
        return None
    total = h * 60 + m
    open_min, last_min = 9 * 60, 13 * 60 + 20
    if not (open_min < total <= last_min):
        return None
    return total - open_min


def validate_swing_entry_fields(fields, existing=None):
    """{key: value} a swing-entry link adds into trading:config.position.swingEntry (matches Worker resolveSwingEntryConfig)."""
    if not isinstance(fields, dict) or not fields or set(fields) - SWING_ENTRY_FIELDS:
        raise _fail('swing_entry_fields')
    merged = {**SWING_ENTRY_DEFAULTS, **(existing or {}), **fields}
    if 'orWindowMinutes' in fields:
        v = fields['orWindowMinutes']
        if type(v) is not int or not (5 <= v <= 60) or v % 5 != 0:
            raise _fail('swing_entry_or_window_minutes')
    if 'rsThreshold' in fields:
        v = fields['rsThreshold']
        if type(v) not in (int, float) or not math.isfinite(v) or not (-0.10 <= v <= 0.10):
            raise _fail('swing_entry_rs_threshold')
    if 'atrMultiplier' in fields:
        v = fields['atrMultiplier']
        if type(v) not in (int, float) or not math.isfinite(v) or not (0.1 <= v <= 5.0):
            raise _fail('swing_entry_atr_multiplier')
    if 'firstSignalStart' in fields:
        offset = _parse_tw_session_offset_minutes(fields['firstSignalStart'])
        if offset is None or offset % 5 != 0:
            raise _fail('swing_entry_first_signal_start')
    or_window = merged['orWindowMinutes']
    first_offset = _parse_tw_session_offset_minutes(merged['firstSignalStart'])
    if first_offset is None or first_offset < or_window + 5:
        raise _fail('swing_entry_first_signal_before_or_window')
    if 'orTouchToleranceTicks' in fields:
        v = fields['orTouchToleranceTicks']
        if type(v) is not int or not (0 <= v <= 5):
            raise _fail('swing_entry_or_touch_tolerance_ticks')
    if 'rsBetaAdjusted' in fields:
        v = fields['rsBetaAdjusted']
        if type(v) is not bool:
            raise _fail('swing_entry_rs_beta_adjusted')
    if 'backfillCutoff' in fields:
        v = fields['backfillCutoff']
        if v is not None:
            raw_cutoff_offset = _parse_tw_session_offset_minutes(v)
            if raw_cutoff_offset is None or raw_cutoff_offset % 5 != 0:
                raise _fail('swing_entry_backfill_cutoff')
    # Cross-field check on merged config on EVERY link (prevents split-link bypass where link 1 sets
    # backfillCutoff and link 2 later moves firstSignalStart past it, and enforces 5m bar boundary).
    if merged['backfillCutoff'] is not None:
        cutoff_offset = _parse_tw_session_offset_minutes(merged['backfillCutoff'])
        if cutoff_offset is None or cutoff_offset % 5 != 0 or cutoff_offset < first_offset:
            raise _fail('swing_entry_backfill_cutoff')
    if 'signalRecheckMaxRetries' in fields:
        v = fields['signalRecheckMaxRetries']
        if type(v) is not int or not (0 <= v <= 5):
            raise _fail('swing_entry_signal_recheck_max_retries')
    if 'signalRecheckMaxWaitMs' in fields:
        v = fields['signalRecheckMaxWaitMs']
        if type(v) is not int or not (0 <= v <= 10_000):
            raise _fail('swing_entry_signal_recheck_max_wait_ms')
    return fields


def apply_swing_entry_fields(config, fields):
    """Add absent trading:config.position.swingEntry fields to raw KV or merged view; present keys never move."""
    result = deepcopy(config)
    position = result.setdefault('position', {})
    if not isinstance(position, dict):
        raise _fail('swing_entry_position_section')
    existing = position.get('swingEntry')
    if existing is not None and not isinstance(existing, dict):
        raise _fail('swing_entry_section')
    validate_swing_entry_fields(fields, existing=existing)
    swing_entry = dict(existing) if existing is not None else {}
    for key, value in fields.items():
        if key in swing_entry:
            raise _fail('swing_entry_field_present:' + key)
        swing_entry[key] = deepcopy(value)
    position['swingEntry'] = swing_entry
    return result


def swing_entry_change_document(trading_config, *, swing_entry_fields, engineering_receipt_checksum, source_reference):
    """Swing-entry link: add absent trading:config.position.swingEntry fields; policy and risk_config stay."""
    l4 = trading_config.get('l4Distribution')
    if not isinstance(l4, dict) or l4.get('scope') != 'paper':
        raise _fail('swing_entry_change_source_policy')
    config = apply_swing_entry_fields(trading_config, swing_entry_fields)
    if not engineering_receipt_checksum or not source_reference:
        raise _fail('review_reference')
    activation = {'schema_version': SWING_ENTRY_SCHEMA, 'scope': 'paper', 'maturity_transfer': False,
        'account_reset': False, 'swing_entry_added_fields': deepcopy(swing_entry_fields),
        'previous_policy_checksum': digest(l4), 'next_policy_checksum': digest(l4),
        'next_policy_identity': (l4.get('opb') or {}).get('approved_policy_identity'),
        'previous_position_checksum': digest(trading_config.get('position')),
        'next_position_checksum': digest(config['position']),
        'engineering_receipt_checksum': engineering_receipt_checksum, 'source_reference': source_reference}
    return activation, config


def _strict_swing_entry_equal(left, right):
    """JSON-strict equality for swingEntry values (bool is never equal to int/float)."""
    if type(left) is bool or type(right) is bool:
        return type(left) is type(right) and left == right
    if type(left) in (int, float) and type(right) in (int, float):
        return math.isfinite(left) and math.isfinite(right) and left == right
    return type(left) is type(right) and left == right


def apply_swing_entry_value_changes(config, swing_entry_changes):
    """Update existing whitelisted trading:config.position.swingEntry fields with strict FROM:TO and merged cross-field checks."""
    if not isinstance(swing_entry_changes, dict) or not swing_entry_changes:
        raise _fail('swing_entry_value_changes')
    result = deepcopy(config)
    position = result.get('position')
    if not isinstance(position, dict):
        raise _fail('swing_entry_position_section')
    swing_entry = position.get('swingEntry')
    if not isinstance(swing_entry, dict):
        raise _fail('swing_entry_section_missing')
    to_fields = {}
    for key, spec in swing_entry_changes.items():
        if not isinstance(key, str) or key not in SWING_ENTRY_FIELDS:
            raise _fail('swing_entry_value_field_not_allowed:' + str(key))
        if not isinstance(spec, dict) or set(spec) != {'from', 'to'}:
            raise _fail('swing_entry_value_spec:' + key)
        if key not in swing_entry:
            raise _fail('swing_entry_value_field_missing:' + key)
        frm, to = spec['from'], spec['to']
        current = swing_entry[key]
        if not _strict_swing_entry_equal(current, frm):
            raise _fail('swing_entry_value_from_mismatch:' + key)
        if _strict_swing_entry_equal(frm, to):
            raise _fail('swing_entry_value_noop:' + key)
        to_fields[key] = to
    validate_swing_entry_fields(to_fields, existing=swing_entry)
    for key, to in to_fields.items():
        swing_entry[key] = deepcopy(to)
    return result


def swing_entry_value_change_document(trading_config, *, swing_entry_changes, engineering_receipt_checksum, source_reference):
    """Swing-entry value-change link (Wei 12/18 AQ): update existing position.swingEntry fields after FROM match."""
    l4 = trading_config.get('l4Distribution')
    if not isinstance(l4, dict) or l4.get('scope') != 'paper':
        raise _fail('swing_entry_value_change_source_policy')
    config = apply_swing_entry_value_changes(trading_config, swing_entry_changes)
    if not engineering_receipt_checksum or not source_reference:
        raise _fail('review_reference')
    activation = {'schema_version': SWING_ENTRY_VALUE_SCHEMA, 'scope': 'paper', 'maturity_transfer': False,
        'account_reset': False, 'swing_entry_changed_fields': deepcopy(swing_entry_changes),
        'previous_policy_checksum': digest(l4), 'next_policy_checksum': digest(l4),
        'next_policy_identity': (l4.get('opb') or {}).get('approved_policy_identity'),
        'previous_position_checksum': digest(trading_config.get('position')),
        'next_position_checksum': digest(config['position']),
        'engineering_receipt_checksum': engineering_receipt_checksum, 'source_reference': source_reference}
    return activation, config


def validate_position_fields(fields):
    """{key: value} a position link adds: whitelisted switches (a real bool; 1, 0, "true" fail),
    the complete l4UnfillableFeedback block, or the executionQuoteMaxAgeMs block."""
    if not isinstance(fields, dict) or not fields or set(fields) - POSITION_FIELDS:
        raise _fail('position_fields')
    if any(type(value) is not bool for key, value in fields.items() if key in POSITION_BOOL_FIELDS):
        raise _fail('position_field_not_bool')
    if 'l4UnfillableFeedback' in fields:
        block = fields['l4UnfillableFeedback']
        if (type(block) is not dict or set(block) != {'enabled', *UNFILLABLE_FEEDBACK_BOUNDS}
                or type(block['enabled']) is not bool
                or any(type(block[key]) is not int or not low <= block[key] <= high
                       for key, (low, high) in UNFILLABLE_FEEDBACK_BOUNDS.items())):
            raise _fail('position_unfillable_feedback')
    if 'executionQuoteMaxAgeMs' in fields:
        block = fields['executionQuoteMaxAgeMs']
        if (type(block) is not dict
                or not (EXECUTION_QUOTE_MAX_AGE_REQUIRED_KEYS <= set(block) <= set(EXECUTION_QUOTE_MAX_AGE_BOUNDS))
                or any(type(block[key]) is not int
                       or not EXECUTION_QUOTE_MAX_AGE_BOUNDS[key][0] <= block[key] <= EXECUTION_QUOTE_MAX_AGE_BOUNDS[key][1]
                       for key in block)
                or block['book'] > block['l5Board']
                or block['book'] > block['l5OddLot']):
            raise _fail('position_execution_quote_max_age')
    return fields


def apply_position_fields(config, fields):
    """Add absent trading:config.position switches to the raw KV or the merged view; a present value never moves."""
    validate_position_fields(fields)
    result = deepcopy(config)
    position = result.setdefault('position', {})
    if not isinstance(position, dict):
        raise _fail('position_section')
    for key, value in fields.items():
        if key in position:
            raise _fail('position_field_present:' + key)
        position[key] = deepcopy(value)
    return result


def position_change_document(trading_config, *, position_fields, engineering_receipt_checksum, source_reference):
    """Position link: add absent trading:config.position switches; the policy and risk_config stay."""
    l4 = trading_config.get('l4Distribution')
    if not isinstance(l4, dict) or l4.get('scope') != 'paper':
        raise _fail('position_change_source_policy')
    config = apply_position_fields(trading_config, position_fields)
    if not engineering_receipt_checksum or not source_reference:
        raise _fail('review_reference')
    activation = {'schema_version': POSITION_SCHEMA, 'scope': 'paper', 'maturity_transfer': False,
        'account_reset': False, 'position_added_fields': deepcopy(position_fields),
        'previous_policy_checksum': digest(l4), 'next_policy_checksum': digest(l4),
        'next_policy_identity': (l4.get('opb') or {}).get('approved_policy_identity'),
        'previous_position_checksum': digest(trading_config.get('position')),
        'next_position_checksum': digest(config['position']),
        'engineering_receipt_checksum': engineering_receipt_checksum, 'source_reference': source_reference}
    return activation, config


def next_circuit_scales_config(trading_config):
    """Remove retired circuit.positionScales.lossStreak once circuit.lossGuard.scale owns P5."""
    l4 = trading_config.get('l4Distribution')
    if not isinstance(l4, dict) or l4.get('scope') != 'paper':
        raise _fail('circuit_scales_source_policy')
    circuit = trading_config.get('circuit')
    if not isinstance(circuit, dict):
        raise _fail('circuit_scales_source')
    loss_guard = circuit.get('lossGuard')
    if not isinstance(loss_guard, dict):
        raise _fail('circuit_scales_loss_guard_missing')
    guard_scale = loss_guard.get('scale')
    if not (type(guard_scale) in (int, float) and math.isfinite(guard_scale) and 0 < guard_scale <= 1):
        raise _fail('circuit_scales_loss_guard_scale_invalid')
    scales = circuit.get('positionScales')
    if not isinstance(scales, dict) or 'lossStreak' not in scales:
        raise _fail('circuit_scales_nothing_to_remove')
    streak_scale = scales['lossStreak']
    if type(streak_scale) not in (int, float) or streak_scale != guard_scale:
        raise _fail('loss_streak_owner_disagrees')
    config = deepcopy(trading_config)
    del config['circuit']['positionScales']['lossStreak']
    return config


def circuit_scales_change_document(trading_config, *, engineering_receipt_checksum, source_reference):
    """Circuit scales link: remove circuit.positionScales.lossStreak; policy and risk_config stay."""
    config = next_circuit_scales_config(trading_config)
    if not engineering_receipt_checksum or not source_reference:
        raise _fail('review_reference')
    l4 = trading_config['l4Distribution']
    activation = {'schema_version': CIRCUIT_SCALES_SCHEMA, 'scope': 'paper', 'maturity_transfer': False,
        'account_reset': False, 'removed_circuit_paths': ['positionScales.lossStreak'],
        'previous_policy_checksum': digest(l4), 'next_policy_checksum': digest(l4),
        'next_policy_identity': (l4.get('opb') or {}).get('approved_policy_identity'),
        'previous_circuit_checksum': digest(trading_config.get('circuit')),
        'next_circuit_checksum': digest(config['circuit']),
        'engineering_receipt_checksum': engineering_receipt_checksum, 'source_reference': source_reference}
    return activation, config


CIRCUIT_DEAD_FIELDS = frozenset({
    'highVolReducedPosPct',
    'positionScales.lossStreak',
    'bullAlignmentThreshold',
})


def next_circuit_dead_fields_config(trading_config, *, target_paths=None):
    """Remove retired circuit dead fields (board#134: highVolReducedPosPct, positionScales.lossStreak; board#939: bullAlignmentThreshold).

    When `target_paths` is supplied (chain replay / validation), removes only those exact paths
    so historical activations remain deterministic even if another retired field was still in KV
    at that earlier step. When `target_paths` is None (prepare), removes every present retired field.
    """
    l4 = trading_config.get('l4Distribution')
    if not isinstance(l4, dict) or l4.get('scope') != 'paper':
        raise _fail('circuit_dead_fields_source_policy')
    circuit = trading_config.get('circuit')
    if not isinstance(circuit, dict):
        raise _fail('circuit_dead_fields_source')
    loss_guard = circuit.get('lossGuard')
    if not isinstance(loss_guard, dict):
        raise _fail('circuit_dead_fields_loss_guard_missing')
    guard_scale = loss_guard.get('scale')
    if isinstance(guard_scale, bool) or type(guard_scale) not in (int, float) or not math.isfinite(guard_scale) or not (0 < guard_scale <= 1):
        raise _fail('circuit_dead_fields_loss_guard_scale_invalid')
    scales = circuit.get('positionScales')
    if not isinstance(scales, dict):
        raise _fail('circuit_dead_fields_position_scales_missing')
    max_pos = circuit.get('maxPositionPct')
    high_vol_scale = scales.get('highVol')
    if (isinstance(max_pos, bool) or type(max_pos) not in (int, float) or not math.isfinite(max_pos) or max_pos <= 0
            or isinstance(high_vol_scale, bool) or type(high_vol_scale) not in (int, float)
            or not math.isfinite(high_vol_scale) or not (0 < high_vol_scale <= 1)):
        raise _fail('high_vol_owner_disagrees')

    if target_paths is not None:
        if (not isinstance(target_paths, list) or not target_paths
                or any(not isinstance(path, str) for path in target_paths)
                or target_paths != sorted(set(target_paths))
                or not set(target_paths) <= CIRCUIT_DEAD_FIELDS):
            raise _fail('circuit_dead_fields_change')
        to_remove = list(target_paths)
    else:
        to_remove = []
        if 'highVolReducedPosPct' in circuit:
            to_remove.append('highVolReducedPosPct')
        if 'lossStreak' in scales:
            to_remove.append('positionScales.lossStreak')
        if 'bullAlignmentThreshold' in circuit:
            to_remove.append('bullAlignmentThreshold')
        to_remove.sort()
        if not to_remove:
            raise _fail('circuit_dead_fields_nothing_to_remove')

    config = deepcopy(trading_config)
    for path in to_remove:
        if path == 'highVolReducedPosPct':
            if 'highVolReducedPosPct' not in circuit:
                raise _fail('high_vol_reduced_pos_pct_missing')
            reduced = circuit['highVolReducedPosPct']
            if isinstance(reduced, bool) or type(reduced) not in (int, float) or not math.isfinite(reduced):
                raise _fail('high_vol_owner_disagrees')
            if max_pos * high_vol_scale != reduced:
                raise _fail('high_vol_owner_disagrees')
            del config['circuit']['highVolReducedPosPct']
        elif path == 'positionScales.lossStreak':
            if 'lossStreak' not in scales:
                raise _fail('circuit_dead_fields_change')
            streak_scale = scales['lossStreak']
            if isinstance(streak_scale, bool) or type(streak_scale) not in (int, float) or streak_scale != guard_scale:
                raise _fail('loss_streak_owner_disagrees')
            del config['circuit']['positionScales']['lossStreak']
        elif path == 'bullAlignmentThreshold':
            if 'bullAlignmentThreshold' not in circuit:
                raise _fail('circuit_dead_fields_change')
            del config['circuit']['bullAlignmentThreshold']
    return config, to_remove


def circuit_dead_fields_change_document(trading_config, *, engineering_receipt_checksum, source_reference):
    """Circuit dead-fields link v2: remove present retired circuit fields (highVolReducedPosPct, positionScales.lossStreak, bullAlignmentThreshold)."""
    config, removed = next_circuit_dead_fields_config(trading_config)
    if not engineering_receipt_checksum or not source_reference:
        raise _fail('review_reference')
    l4 = trading_config['l4Distribution']
    activation = {'schema_version': CIRCUIT_DEAD_FIELDS_SCHEMA, 'scope': 'paper', 'maturity_transfer': False,
        'account_reset': False, 'removed_circuit_paths': removed,
        'previous_policy_checksum': digest(l4), 'next_policy_checksum': digest(l4),
        'next_policy_identity': (l4.get('opb') or {}).get('approved_policy_identity'),
        'previous_circuit_checksum': digest(trading_config.get('circuit')),
        'next_circuit_checksum': digest(config['circuit']),
        'engineering_receipt_checksum': engineering_receipt_checksum, 'source_reference': source_reference}
    return activation, config


def next_intraday_dead_fields_config(trading_config):
    """Remove retired trading:config.intraday fields left unread after board#821 (board#903)."""
    l4 = trading_config.get('l4Distribution')
    if not isinstance(l4, dict) or l4.get('scope') != 'paper':
        raise _fail('intraday_dead_fields_source_policy')
    intraday = trading_config.get('intraday')
    if not isinstance(intraday, dict):
        raise _fail('intraday_dead_fields_source')
    removed = sorted(key for key in INTRADAY_DEAD_FIELDS if key in intraday)
    if not removed:
        raise _fail('intraday_dead_fields_nothing_to_remove')
    config = deepcopy(trading_config)
    for key in removed:
        del config['intraday'][key]
    return config, removed


def intraday_dead_fields_change_document(trading_config, *, engineering_receipt_checksum, source_reference):
    """Intraday dead-fields link (board#903): remove retired intraday fields; policy and risk_config stay."""
    config, removed = next_intraday_dead_fields_config(trading_config)
    if not engineering_receipt_checksum or not source_reference:
        raise _fail('review_reference')
    l4 = trading_config['l4Distribution']
    activation = {
        'schema_version': INTRADAY_DEAD_FIELDS_SCHEMA,
        'scope': 'paper',
        'maturity_transfer': False,
        'account_reset': False,
        'removed_intraday_keys': removed,
        'previous_policy_checksum': digest(l4),
        'next_policy_checksum': digest(l4),
        'next_policy_identity': (l4.get('opb') or {}).get('approved_policy_identity'),
        'previous_intraday_checksum': digest(trading_config.get('intraday')),
        'next_intraday_checksum': digest(config['intraday']),
        'engineering_receipt_checksum': engineering_receipt_checksum,
        'source_reference': source_reference,
    }
    return activation, config


def _adaptive_params_identity(adaptive_params):
    """Project and normalize ml:adaptive_params identically to frozen_policy_identity + runtime_configuration_identity."""
    from services.active8_paper_admission import runtime_configuration_identity
    from services.paired_nav_execution_environment import project_adaptive_params_policy_identity
    projected = project_adaptive_params_policy_identity(adaptive_params)
    wrapped = {'native_execution_policy': {'frozen_kv': {'ml:adaptive_params': projected}}}
    return runtime_configuration_identity(wrapped)['native_execution_policy']['frozen_kv']['ml:adaptive_params']


def apply_adaptive_meta_change(adaptive_params, meta_changes):
    """Update ONLY ml:adaptive_params.meta_layer.immutable_risk_boundaries to the exact code list (board#134/#676)."""
    from services.adaptive import CANONICAL_IMMUTABLE_RISK_BOUNDARIES
    if not isinstance(adaptive_params, dict):
        raise _fail('adaptive_meta_source_invalid')
    if not isinstance(meta_changes, dict) or set(meta_changes) != {ADAPTIVE_META_ALLOWED_PATH}:
        raise _fail('adaptive_meta_path_not_allowed')
    spec = meta_changes[ADAPTIVE_META_ALLOWED_PATH]
    if not isinstance(spec, dict) or set(spec) != {'from', 'to'}:
        raise _fail('adaptive_meta_change_spec_invalid')
    frm, to = spec['from'], spec['to']
    if (not isinstance(frm, list) or not all(isinstance(x, str) for x in frm)
            or not isinstance(to, list) or not all(isinstance(x, str) for x in to)):
        raise _fail('adaptive_meta_values_must_be_string_lists')
    meta_layer = adaptive_params.get('meta_layer')
    if not isinstance(meta_layer, dict) or 'immutable_risk_boundaries' not in meta_layer:
        raise _fail('adaptive_meta_layer_missing')
    current = meta_layer['immutable_risk_boundaries']
    if current != frm:
        raise _fail('adaptive_meta_from_mismatch')
    canonical_to = list(CANONICAL_IMMUTABLE_RISK_BOUNDARIES)
    if to != canonical_to:
        raise _fail('adaptive_meta_to_not_canonical_code')
    if frm == to:
        raise _fail('adaptive_meta_noop')
    result = deepcopy(adaptive_params)
    result['meta_layer']['immutable_risk_boundaries'] = deepcopy(to)
    return result


def adaptive_meta_change_document(trading_config, adaptive_params, *, adaptive_meta_changes,
                                  engineering_receipt_checksum, source_reference):
    """Adaptive meta_layer link: update ml:adaptive_params.meta_layer.immutable_risk_boundaries; trading/risk stay."""
    l4 = trading_config.get('l4Distribution')
    if not isinstance(l4, dict) or l4.get('scope') != 'paper':
        raise _fail('adaptive_meta_change_source_policy')
    next_adaptive = apply_adaptive_meta_change(adaptive_params, adaptive_meta_changes)
    if not engineering_receipt_checksum or not source_reference:
        raise _fail('review_reference')
    activation = {
        'schema_version': ADAPTIVE_META_SCHEMA,
        'scope': 'paper',
        'maturity_transfer': False,
        'account_reset': False,
        'adaptive_meta_changed_fields': deepcopy(adaptive_meta_changes),
        'previous_policy_checksum': digest(l4),
        'next_policy_checksum': digest(l4),
        'next_policy_identity': (l4.get('opb') or {}).get('approved_policy_identity'),
        'previous_adaptive_params_checksum': digest(_adaptive_params_identity(adaptive_params)),
        'next_adaptive_params_checksum': digest(_adaptive_params_identity(next_adaptive)),
        'engineering_receipt_checksum': engineering_receipt_checksum,
        'source_reference': source_reference,
    }
    return activation, next_adaptive


def next_drawdown_halt_owner(trading_config, risk_config):
    """Move circuit.drawdownHalt from trading:config to trading:risk_config.portfolio.drawdownHalt."""
    l4 = trading_config.get('l4Distribution')
    if not isinstance(l4, dict) or l4.get('scope') != 'paper':
        raise _fail('drawdown_halt_source_policy')
    circuit = trading_config.get('circuit')
    if not isinstance(circuit, dict) or 'drawdownHalt' not in circuit:
        raise _fail('drawdown_halt_source_invalid')
    value = circuit['drawdownHalt']
    if isinstance(value, bool) or type(value) not in (int, float) or not math.isfinite(value) or not (0 < value < 1):
        raise _fail('drawdown_halt_source_invalid')
    scale_start = circuit.get('drawdownScaleStart')
    if scale_start is not None:
        if isinstance(scale_start, bool) or type(scale_start) not in (int, float) or not math.isfinite(scale_start) or scale_start >= value:
            raise _fail('drawdown_halt_source_invalid')
    next_risk = apply_risk_fields(risk_config, {'portfolio.drawdownHalt': value})
    next_trading = deepcopy(trading_config)
    del next_trading['circuit']['drawdownHalt']
    return next_trading, next_risk, value


def drawdown_halt_move_document(trading_config, risk_config, *, engineering_receipt_checksum, source_reference):
    """Owner-move link: add trading:risk_config.portfolio.drawdownHalt and remove trading:config.circuit.drawdownHalt."""
    next_trading, next_risk, value = next_drawdown_halt_owner(trading_config, risk_config)
    if not engineering_receipt_checksum or not source_reference:
        raise _fail('review_reference')
    l4 = trading_config['l4Distribution']
    activation = {
        'schema_version': DRAWDOWN_HALT_MOVE_SCHEMA,
        'scope': 'paper',
        'maturity_transfer': False,
        'account_reset': False,
        'moved_value': value,
        'risk_config_added_fields': {'portfolio.drawdownHalt': value},
        'removed_circuit_paths': ['drawdownHalt'],
        'previous_policy_checksum': digest(l4),
        'next_policy_checksum': digest(l4),
        'next_policy_identity': (l4.get('opb') or {}).get('approved_policy_identity'),
        'previous_circuit_checksum': digest(trading_config.get('circuit')),
        'next_circuit_checksum': digest(next_trading['circuit']),
        'previous_risk_config_checksum': digest(risk_config),
        'next_risk_config_checksum': digest(next_risk),
        'engineering_receipt_checksum': engineering_receipt_checksum,
        'source_reference': source_reference,
    }
    return activation, next_trading, next_risk


def next_covariance_estimator_policy(l4, covariance_estimator=None, *, remove=False):
    """Card #1031 (+ SA #2 12/28): update or remove ONLY l4Distribution.sealedExecution.covariance_estimator;
    policy identity is recomputed.

    - Set mode (`remove=False`): accepts strictly `pairwise_fallback_v1` or `constant_correlation_lw_v1`.
      Rejects any other value (including None), non-v2/non-paper source, missing sealedExecution,
      R1 without require_matched_risk_horizon=True, corrupted source policy identity, or canonical no-op.
    - Remove mode (`remove=True`, SA #2): removes `l4Distribution.sealedExecution.covariance_estimator`
      completely (for rollback after a monthly model cutover without rewriting to `pairwise_fallback_v1`)
      so the recomputed `approved_policy_identity` matches the pre-enable policy identity. Rejects if
      the field is already absent or if `covariance_estimator` is also supplied.
    Every other policy field stays byte-identical.
    """
    from services.l4_distribution_runtime import distribution_policy_identity
    from services.l4_opb_selection import is_v2, validate_arms, validate_constraints
    if (not is_v2(l4) or l4.get('scope') != 'paper'
            or not isinstance(l4.get('opb'), dict)
            or not isinstance(l4.get('artifact'), dict)
            or not isinstance(l4.get('constraints'), dict)):
        raise _fail('covariance_estimator_source_not_v2')
    sealed = l4.get('sealedExecution')
    if not isinstance(sealed, dict) or sealed.get('schema_version') != 'l4-sealed-execution-v1':
        raise _fail('covariance_estimator_sealed_execution_missing')
    if type(remove) is not bool:
        raise _fail('covariance_estimator_remove_invalid')
    previous_identity = l4['opb'].get('approved_policy_identity')
    if (not isinstance(previous_identity, str)
            or previous_identity != distribution_policy_identity(l4, l4['artifact']['l3_identity'])):
        raise _fail('covariance_estimator_source_identity')
    if remove:
        if covariance_estimator is not None:
            raise _fail('covariance_estimator_value')
        if 'covariance_estimator' not in sealed:
            raise _fail('covariance_estimator_absent_nothing_to_remove')
        policy = deepcopy(l4)
        del policy['sealedExecution']['covariance_estimator']
    else:
        if type(covariance_estimator) is not str or covariance_estimator not in COVARIANCE_ESTIMATOR_VALUES:
            raise _fail('covariance_estimator_value')
        if covariance_estimator == 'constant_correlation_lw_v1' and sealed.get('require_matched_risk_horizon') is not True:
            raise _fail('covariance_estimator_requires_matched_risk_horizon')
        if sealed.get('covariance_estimator', _ABSENT) == covariance_estimator:
            raise _fail('covariance_estimator_noop')
        policy = deepcopy(l4)
        policy['sealedExecution']['covariance_estimator'] = covariance_estimator
    validate_constraints(policy['constraints'])
    validate_arms(policy)
    policy['opb']['approved_policy_identity'] = distribution_policy_identity(policy, policy['artifact']['l3_identity'])
    if policy['opb']['approved_policy_identity'] == previous_identity:
        raise _fail('covariance_estimator_identity_unchanged')
    return policy


def covariance_estimator_change_document(trading_config, *, covariance_estimator=None, remove=False,
                                         engineering_receipt_checksum, source_reference):
    """Card #1031 (+ SA #2): set or remove l4Distribution.sealedExecution.covariance_estimator; everything else stays."""
    old = trading_config.get('l4Distribution')
    l4 = next_covariance_estimator_policy(old, covariance_estimator, remove=remove)
    if (not isinstance(engineering_receipt_checksum, str) or not engineering_receipt_checksum.strip()
            or not isinstance(source_reference, str) or not source_reference.strip()):
        raise _fail('review_reference')
    activation = {
        'schema_version': COVARIANCE_ESTIMATOR_SCHEMA,
        'scope': 'paper',
        'maturity_transfer': False,
        'account_reset': False,
        'covariance_estimator': None if remove else covariance_estimator,
        'previous_covariance_estimator': old['sealedExecution'].get('covariance_estimator'),
        'previous_policy_identity': old['opb']['approved_policy_identity'],
        'previous_policy_checksum': digest(old),
        'next_policy_checksum': digest(l4),
        'next_policy_identity': l4['opb']['approved_policy_identity'],
        'engineering_receipt_checksum': engineering_receipt_checksum,
        'source_reference': source_reference,
    }
    if remove:
        activation['action'] = 'remove'
    return activation, {**deepcopy(trading_config), 'l4Distribution': l4}


def apply_delisting_auto_sell(config, enabled):
    """Card #1032: update ONLY trading:config.delistingAutoSell.enabled (strict bool); everything else stays."""
    if type(enabled) is not bool:
        raise _fail('delisting_auto_sell_not_bool')
    existing = config.get('delistingAutoSell', _ABSENT)
    if existing is not _ABSENT:
        if (type(existing) is not dict or set(existing) - DELISTING_AUTO_SELL_KEYS
                or ('enabled' in existing and type(existing['enabled']) is not bool)):
            raise _fail('delisting_auto_sell_section_invalid')
        if existing == {'enabled': enabled}:
            raise _fail('delisting_auto_sell_noop')
    result = deepcopy(config)
    result['delistingAutoSell'] = {'enabled': enabled}
    return result


def delisting_auto_sell_change_document(trading_config, *, enabled, engineering_receipt_checksum, source_reference):
    """Card #1032 link: toggle trading:config.delistingAutoSell.enabled (true/false); policy and risk_config stay."""
    l4 = trading_config.get('l4Distribution')
    if not isinstance(l4, dict) or l4.get('scope') != 'paper':
        raise _fail('delisting_auto_sell_source_policy')
    config = apply_delisting_auto_sell(trading_config, enabled)
    if (not isinstance(engineering_receipt_checksum, str) or not engineering_receipt_checksum.strip()
            or not isinstance(source_reference, str) or not source_reference.strip()):
        raise _fail('review_reference')
    existing = trading_config.get('delistingAutoSell')
    previous_enabled = existing.get('enabled') if isinstance(existing, dict) else None
    activation = {
        'schema_version': DELISTING_AUTO_SELL_SCHEMA,
        'scope': 'paper',
        'maturity_transfer': False,
        'account_reset': False,
        'enabled': enabled,
        'previous_enabled': previous_enabled,
        'previous_policy_checksum': digest(l4),
        'next_policy_checksum': digest(l4),
        'next_policy_identity': (l4.get('opb') or {}).get('approved_policy_identity'),
        'previous_delisting_auto_sell_checksum': digest(existing),
        'next_delisting_auto_sell_checksum': digest(config['delistingAutoSell']),
        'engineering_receipt_checksum': engineering_receipt_checksum,
        'source_reference': source_reference,
    }
    return activation, config


def declared_risk_fields(activation):
    """{'section.key...': value} an activation sets in risk_config (the Worker effective view may change only there)."""
    if activation.get('schema_version') in (RISK_SCHEMA, RISK_NESTED_ADD_SCHEMA, DRAWDOWN_HALT_MOVE_SCHEMA):
        return dict(activation.get('risk_config_added_fields') or {})
    if activation.get('schema_version') == RISK_VALUE_SCHEMA:
        changed = activation.get('risk_config_changed_fields') or {}
        return {path: deepcopy(spec['to']) for path, spec in changed.items()
                if isinstance(spec, dict) and 'to' in spec}
    if activation.get('schema_version') == SCHEMA:
        return dict(activation.get('risk_config_filled_fields') or {})
    return {}


def declared_removed_risk_fields(activation):
    """('section.path...', ...) an activation deletes from risk_config."""
    if activation.get('schema_version') == RISK_RETIRED_REMOVE_SCHEMA:
        return tuple(activation.get('removed_risk_paths') or ())
    return ()


def declared_adaptive_meta_fields(activation):
    """{'meta_layer.immutable_risk_boundaries': [...]} an adaptive-meta link declares."""
    if activation.get('schema_version') == ADAPTIVE_META_SCHEMA:
        changed = activation.get('adaptive_meta_changed_fields') or {}
        return {path: deepcopy(spec['to']) for path, spec in changed.items()
                if isinstance(spec, dict) and 'to' in spec}
    return {}


def _reviewed(activation):
    receipt = activation.get('engineering_receipt_checksum')
    source_ref = activation.get('source_reference')
    return (activation.get('scope') == 'paper' and activation.get('maturity_transfer') is False
            and activation.get('account_reset') is False
            and isinstance(receipt, str) and bool(receipt.strip())
            and isinstance(source_ref, str) and bool(source_ref.strip()))


def activation_document(trading_config, risk_config, *, lookback, cost_objective, risk_defaults,
                        engineering_receipt_checksum, source_reference):
    filled = missing_risk_fields(risk_config, risk_defaults)
    config, risk, l4, scales = expected_activation(trading_config, risk_config, lookback=lookback,
                                                   filled=filled, cost_objective=cost_objective)
    if not engineering_receipt_checksum or not source_reference:
        raise _fail('review_reference')
    activation = {'schema_version': SCHEMA, 'scope': 'paper', 'maturity_transfer': False, 'account_reset': False,
        'return_history_lookback_sessions': lookback, 'cost_objective': cost_objective,
        'circuit_position_scales': scales, 'risk_config_filled_fields': filled,
        'previous_policy_checksum': digest(trading_config['l4Distribution']), 'next_policy_checksum': digest(l4),
        'previous_risk_config_checksum': digest(risk_config), 'next_risk_config_checksum': digest(risk),
        'next_policy_identity': l4['opb']['approved_policy_identity'],
        'engineering_receipt_checksum': engineering_receipt_checksum, 'source_reference': source_reference}
    return activation, config, risk


def change_document(trading_config, *, changes, engineering_receipt_checksum, source_reference):
    old = trading_config.get('l4Distribution')
    l4 = next_constraints_policy(old, changes)
    if not engineering_receipt_checksum or not source_reference:
        raise _fail('review_reference')
    activation = {'schema_version': CHANGE_SCHEMA, 'scope': 'paper', 'maturity_transfer': False,
        'account_reset': False, 'changes': deepcopy(changes),
        'previous_policy_checksum': digest(old), 'next_policy_checksum': digest(l4),
        'next_policy_identity': l4['opb']['approved_policy_identity'],
        'engineering_receipt_checksum': engineering_receipt_checksum, 'source_reference': source_reference}
    return activation, {**deepcopy(trading_config), 'l4Distribution': l4}


def expected_configuration(state, activation):
    """The only (trading_config, risk_config) one reviewed activation accepts after `state`."""
    trading, risk = state['trading_config'], state['risk_config']
    if not _reviewed(activation) or activation.get('previous_policy_checksum') != digest(trading.get('l4Distribution')):
        raise _fail('document')
    if activation.get('schema_version') == SCHEMA:
        if not isinstance(activation.get('risk_config_filled_fields'), dict):
            raise _fail('risk_fields')
        config, next_risk, l4, scales = expected_activation(trading, risk,
            lookback=activation.get('return_history_lookback_sessions'),
            filled=activation['risk_config_filled_fields'], cost_objective=activation.get('cost_objective'))
        if (activation.get('circuit_position_scales') != scales
                or activation.get('previous_risk_config_checksum') != digest(risk)
                or activation.get('next_risk_config_checksum') != digest(next_risk)):
            raise _fail('owner_move')
    elif activation.get('schema_version') == CHANGE_SCHEMA:
        l4 = next_constraints_policy(trading.get('l4Distribution'), activation.get('changes'))
        config, next_risk = {**deepcopy(trading), 'l4Distribution': l4}, deepcopy(risk)
    elif activation.get('schema_version') == OPB_CHANGE_SCHEMA:
        l4 = next_opb_policy(trading.get('l4Distribution'), activation.get('opb'))
        config, next_risk = {**deepcopy(trading), 'l4Distribution': l4}, deepcopy(risk)
    elif activation.get('schema_version') == ALLOCATION_REMOVAL_SCHEMA:
        config, removed = next_allocation_config(trading)
        if activation.get('removed_allocation_keys') != removed:
            raise _fail('allocation_removal')
        l4, next_risk = trading['l4Distribution'], deepcopy(risk)
    elif activation.get('schema_version') == RISK_SCHEMA:
        l4 = trading.get('l4Distribution')
        if not isinstance(l4, dict) or l4.get('scope') != 'paper':
            raise _fail('risk_change_source_policy')
        next_risk = apply_risk_fields(risk, activation.get('risk_config_added_fields') or {})
        validate_added_risk_ranges(next_risk, activation.get('risk_config_added_fields') or {})
        if (not activation.get('risk_config_added_fields')
                or activation.get('previous_risk_config_checksum') != digest(risk)
                or activation.get('next_risk_config_checksum') != digest(next_risk)
                or activation.get('next_policy_checksum') != activation.get('previous_policy_checksum')):
            raise _fail('risk_change')
        config = deepcopy(trading)
    elif activation.get('schema_version') == RISK_NESTED_ADD_SCHEMA:
        l4 = trading.get('l4Distribution')
        if not isinstance(l4, dict) or l4.get('scope') != 'paper':
            raise _fail('risk_nested_add_source_policy')
        added = activation.get('risk_config_added_fields')
        next_risk = apply_risk_nested_fields(risk, added)
        validate_added_risk_ranges(next_risk, added)
        if (activation.get('previous_risk_config_checksum') != digest(risk)
                or activation.get('next_risk_config_checksum') != digest(next_risk)
                or activation.get('next_policy_checksum') != activation.get('previous_policy_checksum')):
            raise _fail('risk_nested_add')
        config = deepcopy(trading)
    elif activation.get('schema_version') == RISK_RETIRED_REMOVE_SCHEMA:
        l4 = trading.get('l4Distribution')
        if not isinstance(l4, dict) or l4.get('scope') != 'paper':
            raise _fail('risk_retired_remove_source_policy')
        removed = activation.get('removed_risk_paths')
        next_risk = apply_risk_retired_removals(risk, removed)
        if (list(removed) != sorted(removed)
                or activation.get('previous_risk_config_checksum') != digest(risk)
                or activation.get('next_risk_config_checksum') != digest(next_risk)
                or activation.get('next_policy_checksum') != activation.get('previous_policy_checksum')):
            raise _fail('risk_retired_remove')
        config = deepcopy(trading)
    elif activation.get('schema_version') == RISK_VALUE_SCHEMA:
        l4 = trading.get('l4Distribution')
        if not isinstance(l4, dict) or l4.get('scope') != 'paper':
            raise _fail('risk_value_change_source_policy')
        next_risk = apply_risk_value_changes(risk, activation.get('risk_config_changed_fields'))
        if (activation.get('previous_risk_config_checksum') != digest(risk)
                or activation.get('next_risk_config_checksum') != digest(next_risk)
                or activation.get('next_policy_checksum') != activation.get('previous_policy_checksum')):
            raise _fail('risk_value_change')
        config = deepcopy(trading)
    elif activation.get('schema_version') == FEES_SCHEMA:
        l4 = trading.get('l4Distribution')
        if not isinstance(l4, dict) or l4.get('scope') != 'paper':
            raise _fail('fees_change_source_policy')
        config = apply_fees_fields(trading, activation.get('fees_added_fields'))
        if (activation.get('previous_fees_checksum') != digest(trading.get('fees'))
                or activation.get('next_fees_checksum') != digest(config['fees'])
                or activation.get('next_policy_checksum') != activation.get('previous_policy_checksum')):
            raise _fail('fees_change')
        next_risk = deepcopy(risk)
    elif activation.get('schema_version') == SWING_ENTRY_SCHEMA:
        l4 = trading.get('l4Distribution')
        if not isinstance(l4, dict) or l4.get('scope') != 'paper':
            raise _fail('swing_entry_change_source_policy')
        config = apply_swing_entry_fields(trading, activation.get('swing_entry_added_fields'))
        if (activation.get('previous_position_checksum') != digest(trading.get('position'))
                or activation.get('next_position_checksum') != digest(config['position'])
                or activation.get('next_policy_checksum') != activation.get('previous_policy_checksum')):
            raise _fail('swing_entry_change')
        next_risk = deepcopy(risk)
    elif activation.get('schema_version') == SWING_ENTRY_VALUE_SCHEMA:
        l4 = trading.get('l4Distribution')
        if not isinstance(l4, dict) or l4.get('scope') != 'paper':
            raise _fail('swing_entry_value_change_source_policy')
        config = apply_swing_entry_value_changes(trading, activation.get('swing_entry_changed_fields'))
        if (activation.get('previous_position_checksum') != digest(trading.get('position'))
                or activation.get('next_position_checksum') != digest(config['position'])
                or activation.get('next_policy_checksum') != activation.get('previous_policy_checksum')):
            raise _fail('swing_entry_value_change')
        next_risk = deepcopy(risk)
    elif activation.get('schema_version') == POSITION_SCHEMA:
        l4 = trading.get('l4Distribution')
        if not isinstance(l4, dict) or l4.get('scope') != 'paper':
            raise _fail('position_change_source_policy')
        config = apply_position_fields(trading, activation.get('position_added_fields'))
        if (activation.get('previous_position_checksum') != digest(trading.get('position'))
                or activation.get('next_position_checksum') != digest(config['position'])
                or activation.get('next_policy_checksum') != activation.get('previous_policy_checksum')):
            raise _fail('position_change')
        next_risk = deepcopy(risk)
    elif activation.get('schema_version') == CIRCUIT_SCALES_SCHEMA:
        config = next_circuit_scales_config(trading)
        if (activation.get('removed_circuit_paths') != ['positionScales.lossStreak']
                or activation.get('previous_circuit_checksum') != digest(trading.get('circuit'))
                or activation.get('next_circuit_checksum') != digest(config['circuit'])
                or activation.get('next_policy_checksum') != activation.get('previous_policy_checksum')):
            raise _fail('circuit_scales_change')
        l4, next_risk = trading['l4Distribution'], deepcopy(risk)
    elif activation.get('schema_version') == CIRCUIT_DEAD_FIELDS_SCHEMA:
        config, removed = next_circuit_dead_fields_config(trading, target_paths=activation.get('removed_circuit_paths'))
        if (activation.get('removed_circuit_paths') != removed
                or activation.get('previous_circuit_checksum') != digest(trading.get('circuit'))
                or activation.get('next_circuit_checksum') != digest(config['circuit'])
                or activation.get('next_policy_checksum') != activation.get('previous_policy_checksum')):
            raise _fail('circuit_dead_fields_change')
        l4, next_risk = trading['l4Distribution'], deepcopy(risk)
    elif activation.get('schema_version') == INTRADAY_DEAD_FIELDS_SCHEMA:
        config, removed = next_intraday_dead_fields_config(trading)
        if (activation.get('removed_intraday_keys') != removed
                or activation.get('previous_intraday_checksum') != digest(trading.get('intraday'))
                or activation.get('next_intraday_checksum') != digest(config['intraday'])
                or activation.get('next_policy_checksum') != activation.get('previous_policy_checksum')):
            raise _fail('intraday_dead_fields_change')
        l4, next_risk = trading['l4Distribution'], deepcopy(risk)
    elif activation.get('schema_version') == ADAPTIVE_META_SCHEMA:
        l4 = trading.get('l4Distribution')
        if not isinstance(l4, dict) or l4.get('scope') != 'paper':
            raise _fail('adaptive_meta_change_source_policy')
        adaptive = state.get('adaptive_params')
        next_adaptive = apply_adaptive_meta_change(adaptive, activation.get('adaptive_meta_changed_fields'))
        if (activation.get('previous_adaptive_params_checksum') != digest(_adaptive_params_identity(adaptive))
                or activation.get('next_adaptive_params_checksum') != digest(_adaptive_params_identity(next_adaptive))
                or activation.get('next_policy_checksum') != activation.get('previous_policy_checksum')):
            raise _fail('adaptive_meta_change')
        config, next_risk = deepcopy(trading), deepcopy(risk)
        state['_next_adaptive_params'] = next_adaptive
    elif activation.get('schema_version') == DRAWDOWN_HALT_MOVE_SCHEMA:
        config, next_risk, value = next_drawdown_halt_owner(trading, risk)
        if (activation.get('moved_value') != value
                or activation.get('risk_config_added_fields') != {'portfolio.drawdownHalt': value}
                or activation.get('removed_circuit_paths') != ['drawdownHalt']
                or activation.get('previous_circuit_checksum') != digest(trading.get('circuit'))
                or activation.get('next_circuit_checksum') != digest(config['circuit'])
                or activation.get('previous_risk_config_checksum') != digest(risk)
                or activation.get('next_risk_config_checksum') != digest(next_risk)
                or activation.get('next_policy_checksum') != activation.get('previous_policy_checksum')):
            raise _fail('drawdown_halt_owner_move')
        l4 = trading['l4Distribution']
    elif activation.get('schema_version') == COVARIANCE_ESTIMATOR_SCHEMA:
        old_l4 = trading.get('l4Distribution')
        action = activation.get('action', 'set')
        if action == 'remove':
            if activation.get('covariance_estimator') is not None:
                raise _fail('covariance_estimator_change')
            l4 = next_covariance_estimator_policy(old_l4, None, remove=True)
        elif action == 'set':
            l4 = next_covariance_estimator_policy(old_l4, activation.get('covariance_estimator'))
        else:
            raise _fail('covariance_estimator_change')
        if (activation.get('previous_covariance_estimator') != old_l4['sealedExecution'].get('covariance_estimator')
                or activation.get('previous_policy_identity') != old_l4['opb'].get('approved_policy_identity')):
            raise _fail('covariance_estimator_change')
        config, next_risk = {**deepcopy(trading), 'l4Distribution': l4}, deepcopy(risk)
    elif activation.get('schema_version') == DELISTING_AUTO_SELL_SCHEMA:
        l4 = trading.get('l4Distribution')
        if not isinstance(l4, dict) or l4.get('scope') != 'paper':
            raise _fail('delisting_auto_sell_source_policy')
        config = apply_delisting_auto_sell(trading, activation.get('enabled'))
        existing = trading.get('delistingAutoSell')
        previous_enabled = existing.get('enabled') if isinstance(existing, dict) else None
        if (activation.get('previous_enabled') is not previous_enabled
                or activation.get('previous_delisting_auto_sell_checksum') != digest(existing)
                or activation.get('next_delisting_auto_sell_checksum') != digest(config['delistingAutoSell'])
                or activation.get('next_policy_checksum') != activation.get('previous_policy_checksum')):
            raise _fail('delisting_auto_sell_change')
        next_risk = deepcopy(risk)
    else:
        raise _fail('schema')
    if (activation.get('next_policy_checksum') != digest(l4)
            or activation.get('next_policy_identity') != l4['opb']['approved_policy_identity']):
        raise _fail('next_policy')
    return config, next_risk


def validate_activation_chain(before, after, chain):
    """Accept exactly the recomputed chain, then restore `after` to `before` for the pin."""
    from services.l4_opb_selection import is_v3, validate_arms
    fail = lambda: RuntimeError('l4_execution_policy_activation_invalid')
    if not isinstance(chain, list) or not chain or not all(isinstance(a, dict) for a in chain):
        raise fail()
    before_adaptive = ((before.get('native_execution_policy') or {}).get('frozen_kv') or {}).get('ml:adaptive_params')
    after_adaptive = ((after.get('native_execution_policy') or {}).get('frozen_kv') or {}).get('ml:adaptive_params')
    state = {'trading_config': before['trading_config'], 'risk_config': before['risk_config'],
             'adaptive_params': deepcopy(before_adaptive)}
    seen_v3_by_id, seen_v3_by_digest = {}, {}
    adaptive_touched = False

    def _track_v3_arms(trading):
        l4 = trading.get('l4Distribution')
        if not is_v3(l4):
            return
        for arm_id, _, def_digest in validate_arms(l4):
            if arm_id in seen_v3_by_id and seen_v3_by_id[arm_id] != def_digest:
                raise _fail('opb_change_v3_arm_redefined:' + arm_id)
            if def_digest in seen_v3_by_digest and seen_v3_by_digest[def_digest] != arm_id:
                raise _fail('opb_change_v3_arm_renamed:' + seen_v3_by_digest[def_digest] + '->' + arm_id)
            seen_v3_by_id[arm_id] = def_digest
            seen_v3_by_digest[def_digest] = arm_id

    try:
        _track_v3_arms(state['trading_config'])
        for activation in chain:
            trading, risk = expected_configuration(state, activation)
            next_adaptive = state.pop('_next_adaptive_params', state['adaptive_params'])
            if activation.get('schema_version') == ADAPTIVE_META_SCHEMA:
                adaptive_touched = True
            _track_v3_arms(trading)
            state = {'trading_config': trading, 'risk_config': risk, 'adaptive_params': next_adaptive}
    except (KeyError, TypeError, ValueError):
        raise fail()
    if (digest(after['trading_config']) != digest(state['trading_config'])
            or digest(after['risk_config']) != digest(state['risk_config'])):
        raise fail()
    if adaptive_touched:
        if digest(_adaptive_params_identity(after_adaptive)) != digest(_adaptive_params_identity(state['adaptive_params'])):
            raise fail()
    for flag in LIVE_FLAGS:
        if str(after['native_execution_policy']['variables'].get(flag, '')).lower() not in ('0', 'false', 'off', 'disabled'):
            raise fail()
    after['trading_config'] = deepcopy(before['trading_config'])
    after['risk_config'] = deepcopy(before['risk_config'])
    if adaptive_touched:
        after['native_execution_policy']['frozen_kv']['ml:adaptive_params'] = deepcopy(before_adaptive)


def manifest_chain(manifest):
    """Reviewed activations of one release; the v1 single-activation field still reads."""
    if 'policy_activations' in manifest:
        return manifest['policy_activations']
    return [manifest['policy_activation']] if 'policy_activation' in manifest else []


def named_chain(change):
    """Checksums a grant names: a prefix of the release chain."""
    if isinstance(change, dict) and set(change) == {'activation_checksums'}:
        return change['activation_checksums']
    if isinstance(change, dict) and set(change) == {'activation_checksum'}:
        return [change['activation_checksum']]
    return None


def policy_keys(behavior):
    if 'policy_runtime_admissions' in behavior:
        return list(behavior['policy_runtime_admissions'])
    return [behavior['policy_runtime_admission']] if behavior.get('policy_runtime_admission') else []


def with_policy_activations(manifest, behavior, *, chain, keys):
    """Release manifest edits that let one source release also stage P1..Pn policy grants.

    Call before the source grant is built: its manifest checksum covers the
    chain, and the source grant itself still pins the old configuration.
    """
    if (not chain or len(chain) != len(keys) or len(set(keys)) != len(keys)
            or behavior.get('runtime_admission') in keys
            or any(a.get('schema_version') not in SCHEMAS for a in chain)):
        raise _fail('release_policy_keys')
    manifest = {k: deepcopy(v) for k, v in manifest.items() if k != 'policy_activation'}
    behavior = {k: deepcopy(v) for k, v in behavior.items() if k != 'policy_runtime_admission'}
    return ({**manifest, 'policy_activations': deepcopy(chain)},
            {**behavior, 'policy_runtime_admissions': list(keys)})


def policy_grants(source_grant, packets):
    """P1..Pn: grant k = the S grant with packet k's configuration, naming the chain prefix 1..k."""
    from services.paired_nav_execution_environment import project_adaptive_params_policy_identity
    grants = []
    current_adaptive_identity = None
    for count, packet in enumerate(packets, 1):
        grant = deepcopy(source_grant)
        grant['configuration']['trading_config'] = deepcopy(packet['next_merged_config'])
        grant['configuration']['risk_config'] = deepcopy(packet['next_risk_config'])
        if 'next_adaptive_identity' in packet:
            current_adaptive_identity = deepcopy(packet['next_adaptive_identity'])
        elif 'next_adaptive_params' in packet:
            current_adaptive_identity = project_adaptive_params_policy_identity(packet['next_adaptive_params'])
        if current_adaptive_identity is not None:
            grant['configuration'].setdefault('native_execution_policy', {}).setdefault('frozen_kv', {})['ml:adaptive_params'] = deepcopy(current_adaptive_identity)
        grant['approved_l4_execution_policy_change'] = {
            'activation_checksums': [digest(p['activation']) for p in packets[:count]]}
        grant['approval_checksum'] = digest({k: v for k, v in grant.items() if k != 'approval_checksum'})
        grants.append(grant)
    require_distinct_grant_identities(source_grant, grants)
    return grants


def require_distinct_grant_identities(source_grant, grants):
    """S and P1..Pn must each have their own runtime identity.

    verify_active_approval finds the live step by runtime identity, so a packet that leaves the
    identity unchanged is a no-op step. Checked where grants are built and again wherever a grants
    file is staged or activated, so a hand-made or pre-check file cannot stage an ambiguous chain.
    """
    from services.active8_paper_admission import runtime_configuration_identity
    identities = [digest(runtime_configuration_identity(g['configuration'])) for g in (source_grant, *grants)]
    if len(set(identities)) != len(identities):
        raise _fail('policy_grant_identity_not_distinct')


KV_KEYS = ('trading:config', 'trading:risk_config', 'ml:adaptive_params')


def chain_states(chain):
    """Raw KV values at S (0) and after each packet (1..n); packets must link end to start."""
    first = chain[0]
    adaptive_packets = [p for p in chain if 'ml:adaptive_params' in p.get('write_order', ()) or 'rollback_adaptive_params' in p]
    track_adaptive = bool(adaptive_packets)
    initial_state = {'trading:config': first['rollback_config'], 'trading:risk_config': first['rollback_risk_config']}
    if track_adaptive:
        if 'rollback_adaptive_params' not in adaptive_packets[0]:
            raise _fail('chain_not_linked')
        initial_state['ml:adaptive_params'] = adaptive_packets[0]['rollback_adaptive_params']
    states = [initial_state]
    for packet in chain:
        if (packet['rollback_config'] != states[-1]['trading:config']
                or packet['rollback_risk_config'] != states[-1]['trading:risk_config']
                or set(packet['write_order']) - set(KV_KEYS) or set(packet['rollback_order']) != set(packet['write_order'])):
            raise _fail('chain_not_linked')
        next_state = {'trading:config': packet['next_config'], 'trading:risk_config': packet['next_risk_config']}
        if track_adaptive:
            if 'ml:adaptive_params' in packet.get('write_order', ()) or 'rollback_adaptive_params' in packet:
                if ('rollback_adaptive_params' not in packet or 'next_adaptive_params' not in packet
                        or packet['rollback_adaptive_params'] != states[-1]['ml:adaptive_params']):
                    raise _fail('chain_not_linked')
                next_state['ml:adaptive_params'] = packet['next_adaptive_params']
            else:
                next_state['ml:adaptive_params'] = states[-1]['ml:adaptive_params']
        states.append(next_state)
    return states


def step_writes(chain, current, target):
    """(start, writes) for one adjacent step to state `target`; resumes a step whose first writes landed.

    `current` is the raw KV now. Forward steps follow the packet's write order,
    backward steps its rollback order; any other KV value is drift.
    """
    states = chain_states(chain)
    active_keys = tuple(states[0].keys())
    if type(target) is not int or not 0 <= target < len(states):
        raise _fail('step_target')
    if all(current[key] == states[target][key] for key in active_keys):
        return target, []
    for start, packet, order in ((target - 1, chain[target - 1] if target > 0 else None, 'write_order'),
                                 (target + 1, chain[target] if target + 1 < len(states) else None, 'rollback_order')):
        if packet is None:
            continue
        writes = [(key, states[start][key], states[target][key]) for key in packet[order]
                  if states[start][key] != states[target][key]]
        state = dict(states[start])
        for done in range(len(writes)):
            if all(current[key] == state[key] for key in active_keys):
                return start, writes[done:]
            key, _, value = writes[done]
            state[key] = value
    raise _fail('production_config_drift_or_step_not_adjacent')
