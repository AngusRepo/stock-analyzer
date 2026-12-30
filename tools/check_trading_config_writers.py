"""Card #1032: Audit trading:config settings lacking an official write tool + CI ratchet gate.

Inspects BOTH:
  1. `config/kv/manifest.json` (`keys["trading:config"]["fields"]`, non-deprecated, non-optuna)
  2. `worker/src/lib/tradingConfig.ts` (optional switches/fields on `TradingConfig` and
     `sealedExecution` keys in `validateTradingConfig`)

Computes the official write tool coverage strictly by introspecting live production Python code
(`ml-controller/services/l4_policy_activation.py`, `ml-controller/services/l4_opb_selection.py`,
`ml-controller/services/r33_cutover.py`, `tools/activate_l4_policy.py`,
`tools/seed_strategy_governance_kv.py`) rather than trusting unverified prose in manifest.json.

Ratchet CI gate:
  - Any NEW trading:config field or switch lacking a code-verified official write tool FAILS RED.
  - Any entry in `LEGACY_UNWRITABLE_TRADING_CONFIG_FIELDS` that gains an official write tool (or is
    removed from manifest/TradingConfig) FAILS RED so the legacy list ratchets strictly downward.
  - Any `written_by` claim in `manifest.json` pointing to `activate_l4_policy.py` or
    `seed_strategy_governance_kv.py` must be backed by a real code-verified writer.

Usage:
  python3 tools/check_trading_config_writers.py [--format text|markdown|json] [--check]
"""
from __future__ import annotations

import argparse
import importlib.util
import json
from pathlib import Path
import re
import sys
from typing import Any

REPO = Path(__file__).resolve().parents[1]
# Every TradingConfig leaf (required fields and named interfaces included) that had no official write
# tool when the gate landed. One path per line; only ever remove lines.
UNWRITABLE_BASELINE = 'tools/trading_config_unwritable_baseline.txt'
# Sub-fields audited through their parent entry. A new sub-field must be added here together with its
# write path (e.g. the prepare-swing-entry key allowlist), otherwise it would hide behind the parent.
PARENT_AUDITED_SUBFIELDS = {
    'position.executionQuoteMaxAgeMs': {'book', 'l5Board', 'l5OddLot', 'oddLotConnectionAlive',
                                        'oddLotStaleBoardPriceMaxTicks', 'signal'},
    'position.l4Rotation': {'consecutiveAttentionDays', 'pooledFallback', 'simtradeLookbackMinutes'},
    'position.l4UnfillableFeedback': {'blockSessions', 'consecutiveSessions', 'enabled'},
    'position.l5MinDepthLevels': {'boardLot', 'oddLot'},
    'position.swingEntry': {'atrMultiplier', 'backfillCutoff', 'firstSignalStart', 'orTouchToleranceTicks',
                            'orWindowMinutes', 'rsBetaAdjusted', 'rsThreshold', 'signalRecheckMaxRetries',
                            'signalRecheckMaxWaitMs'},
    'screener.dispositionPrecursor': {'enabled', 'listedConsecutiveDays', 'otcConsecutiveDays', 'refreshTtlMinutes'},
}

# Structural containers, Optuna-managed overlays, or explicitly retired compatibility fields in
# `TradingConfig` (worker/src/lib/tradingConfig.ts) that are NOT standalone human-toggled switches.
EXCLUDED_TS_OPTIONAL_PATHS = frozenset({
    'l4Distribution',               # policy container; subfields tracked individually
    'l4R2Learning',                 # private research shadow container
    'sltp_per_regime',              # Optuna per-regime overlay container
    'sltp_per_regime.bull_market',
    'sltp_per_regime.volatile',
    'sltp_per_regime.sideways',
    'sltp_per_regime.bear_market',
    'screener.emergingResearchSize',  # retired (screenerPolicy fixed at 0)
})

# Structural / immutable calibration metadata keys in `l4Distribution.sealedExecution`.
# Any OTHER key added to `validateTradingConfig`'s `sealedExecution` allowlist (e.g.
# `covariance_estimator` in PR #1003 or any future switch) MUST have an official write tool.
SEALED_EXECUTION_STRUCTURAL_KEYS = frozenset({
    'schema_version',
    'rotation_mode',
    'expiry',
    'require_matched_risk_horizon',
    'uncertainty_calibration_checksum',
    'minimum_calibration_dates',
    'execution_cost_calibration_checksum',
    'minimum_cost_observations',
    'minimum_covariance_windows',
})

# Frozen historical baseline (audited 2026-12-28 for Card #1032): trading:config fields/switches
# that currently have NO official write tool (or only a retirement/v2-migration path).
# NEVER add new switches here — add a real prepare-* link in tools/activate_l4_policy.py instead.
LEGACY_UNWRITABLE_TRADING_CONFIG_FIELDS: dict[str, str] = {
    # --- Registered in config/kv/manifest.json (trading:config) ---
    'alphaFramework.riskOverlay.extremeVolAdmissionConfidence': 'manifest: no official write tool (monthly calibration reads live KV)',
    'alphaFramework.riskOverlay.extremeVolAdmissionEwcBandwidth': 'manifest: no official write tool (monthly calibration reads live KV)',
    'alphaFramework.riskOverlay.extremeVolAdmissionMinDays': 'manifest: no official write tool (monthly calibration reads live KV)',
    'alphaFramework.riskOverlay.extremeVolAdmissionMinRows': 'manifest: no official write tool (monthly calibration reads live KV)',
    'alphaFramework.riskOverlay.extremeVolAdmissionQuantiles': 'manifest: no official write tool (monthly calibration reads live KV)',
    'alphaFramework.riskOverlay.extremeVolThreshold': 'manifest: no official write tool (human-owned overlay threshold)',
    'alphaFramework.riskOverlay.liquidityPoolMedianRatio': 'manifest: no official write tool (pre-registered overlay A threshold)',
    'circuit.layer7.cohorts': 'manifest: no official write tool (P7 cohort policy)',
    'circuit.layer7.excessThreshold': 'manifest: no official write tool (P7 cohort policy)',
    'circuit.layer7.lookbackCalendarDays': 'manifest: no official write tool (P7 cohort policy)',
    'circuit.layer7.maxEvidenceAgeSessions': 'manifest: no official write tool (P7 cohort policy)',
    'circuit.layer7.minNegativeCohorts': 'manifest: no official write tool (P7 cohort policy)',
    'circuit.layer7.minPicksPerCohort': 'manifest: no official write tool (P7 cohort policy)',
    'circuit.layer7.minPoolRowsPerCohort': 'manifest: no official write tool (P7 cohort policy)',
    'circuit.layer7.minVerifiedCoverage': 'manifest: no official write tool (P7 cohort policy)',
    'circuit.layer7ScaleRatio': 'manifest: no official write tool (P7 single-name cap scale)',
    'circuit.maxPositionPct': 'manifest: no official write tool (human risk policy; Phase 2 moves to risk_config)',
    'circuit.positionScales': 'manifest: removal-only tool (prepare-circuit-scales only strips retired lossStreak; no value-update tool)',
    'l4Distribution.opb.market_proxy': 'manifest: v2->v3 prepare-opb only; immutable on live v3->v3 (OPB_V3_MUTABLE_KEYS excludes market_proxy)',
    'mlTraining.priceLookbackSessions': 'manifest: no official write tool (board#214 fixed lookback)',
    'position.l4Rotation': 'manifest: no official write tool (board#802 pooledFallback switch + attention/simtrade bounds)',
    'regimePolicy.exposureAdjustment': 'manifest: no official write tool (non-L4 five-slot exposure tilt)',
    'regimePolicy.l1VetoConfirmSessions': 'manifest: no official write tool (L1 regime veto confirmation sessions)',
    'regimePolicy.strategySupportedRegimes': 'manifest: no official write tool (per-strategy L1 regime map)',
    'screener.dispositionPrecursor': 'manifest: no official write tool (board#912 enabled switch + consecutive days / TTL)',
    # --- Optional fields in worker/src/lib/tradingConfig.ts (not yet in manifest.json) ---
    'L2_formula.adaptive_params_max_age_days': 'tradingConfig.ts optional: no official write tool (FG-02/03 adaptive params staleness cap)',
    'L2_formula.medium_risk_levels': 'tradingConfig.ts optional: no official write tool (canonical medium risk levels)',
    'position.cooldownDays': 'tradingConfig.ts optional: no official write tool (board#601 post-exit cooldown days)',
    'position.l4EntryContinuationDeadline': 'tradingConfig.ts optional: no official write tool (E1 continuation/swing entry deadline)',
    'position.l5MinDepthLevels': 'tradingConfig.ts optional: no official write tool (board#710 T3 L5 depth floor)',
    'screener.candidatePoolSize': 'tradingConfig.ts optional: no official write tool (screener enrichment pool size)',
    'screener.delistingMonitorMaxRecentSessions': 'tradingConfig.ts optional: no official write tool (HL1-4#a delisting monitor sessions)',
    'screener.mlShortlistSize': 'tradingConfig.ts optional: no official write tool (screener ML shortlist size)',
    'screener.scoreCalibrationEnabled': 'tradingConfig.ts optional: no official write tool (screener score calibration boolean switch)',
    'screener.scoreCalibrationMinSize': 'tradingConfig.ts optional: no official write tool (screener score calibration min size)',
    'screener.scoreCalibrationPercentileWeight': 'tradingConfig.ts optional: no official write tool (screener score calibration weight)',
    'screener.scoreCalibrationZScoreWeight': 'tradingConfig.ts optional: no official write tool (screener score calibration weight)',
}


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f'unable_to_load_module:{path}')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def discover_official_writers(repo: Path = REPO) -> dict[str, dict[str, Any]]:
    """Derive code-verified official write tools for trading:config paths."""
    controller = str((repo / 'ml-controller').resolve())
    if controller not in sys.path:
        sys.path.insert(0, controller)

    from services import l4_opb_selection, l4_policy_activation, r33_cutover

    activate_tool = _load_module('_audit_activate_l4_policy', repo / 'tools/activate_l4_policy.py')
    seed_gov_tool = _load_module('_audit_seed_strategy_governance_kv', repo / 'tools/seed_strategy_governance_kv.py')

    link_commands = set(activate_tool.LINK_COMMANDS)
    schemas = set(l4_policy_activation.SCHEMAS)

    writers: dict[str, dict[str, Any]] = {}

    def register(path: str, *, tool: str, mode: str, schema: str | None = None) -> None:
        writers[path] = {'tool': tool, 'mode': mode, **({'schema': schema} if schema else {})}

    # 1. l4-policy-constraints-change-v1 (`prepare-change`)
    if (l4_policy_activation.CHANGE_SCHEMA in schemas
            and 'prepare-change' in link_commands):
        for key in sorted(l4_opb_selection.ALLOCATOR_KEYS - l4_policy_activation.FIXED_CONSTRAINTS):
            register(
                f'l4Distribution.constraints.{key}',
                tool='tools/activate_l4_policy.py prepare-change',
                mode='update',
                schema=l4_policy_activation.CHANGE_SCHEMA,
            )

    # 2. l4-policy-opb-schema-change-v1 (`prepare-opb`, live v3->v3 mutable keys)
    if (l4_policy_activation.OPB_CHANGE_SCHEMA in schemas
            and 'prepare-opb' in link_commands):
        for key in sorted(l4_policy_activation.OPB_V3_MUTABLE_KEYS):
            register(
                f'l4Distribution.opb.{key}',
                tool='tools/activate_l4_policy.py prepare-opb',
                mode='update',
                schema=l4_policy_activation.OPB_CHANGE_SCHEMA,
            )

    # 3. l4-policy-covariance-estimator-change-v1 (`prepare-covariance-estimator`, Card #1031)
    if (getattr(l4_policy_activation, 'COVARIANCE_ESTIMATOR_SCHEMA', None) in schemas
            and 'prepare-covariance-estimator' in link_commands):
        register(
            'l4Distribution.sealedExecution.covariance_estimator',
            tool='tools/activate_l4_policy.py prepare-covariance-estimator',
            mode='update',
            schema=l4_policy_activation.COVARIANCE_ESTIMATOR_SCHEMA,
        )

    # 4. l4-policy-delisting-auto-sell-change-v1 (`prepare-delisting-auto-sell`, Card #1032)
    if (getattr(l4_policy_activation, 'DELISTING_AUTO_SELL_SCHEMA', None) in schemas
            and 'prepare-delisting-auto-sell' in link_commands):
        for path in ('delistingAutoSell', 'delistingAutoSell.enabled'):
            register(
                path,
                tool='tools/activate_l4_policy.py prepare-delisting-auto-sell',
                mode='toggle',
                schema=l4_policy_activation.DELISTING_AUTO_SELL_SCHEMA,
            )

    # 5. l4-policy-fees-change-v1 (`prepare-fees`, add-only)
    if (l4_policy_activation.FEES_SCHEMA in schemas
            and 'prepare-fees' in link_commands):
        for key in sorted(l4_policy_activation.FEES_FIELDS):
            register(
                f'fees.{key}',
                tool='tools/activate_l4_policy.py prepare-fees',
                mode='add_only',
                schema=l4_policy_activation.FEES_SCHEMA,
            )

    # 6. l4-policy-position-change-v1 (`prepare-position`, add-only)
    if (l4_policy_activation.POSITION_SCHEMA in schemas
            and 'prepare-position' in link_commands):
        for key in sorted(l4_policy_activation.POSITION_FIELDS):
            register(
                f'position.{key}',
                tool='tools/activate_l4_policy.py prepare-position',
                mode='add_only',
                schema=l4_policy_activation.POSITION_SCHEMA,
            )

    # 7. l4-policy-swing-entry-change-v1 & l4-policy-swing-entry-value-change-v1
    if (l4_policy_activation.SWING_ENTRY_SCHEMA in schemas
            and l4_policy_activation.SWING_ENTRY_VALUE_SCHEMA in schemas
            and {'prepare-swing-entry', 'prepare-swing-entry-value'} <= link_commands):
        register(
            'position.swingEntry',
            tool='tools/activate_l4_policy.py prepare-swing-entry / prepare-swing-entry-value',
            mode='add_and_update',
            schema=f'{l4_policy_activation.SWING_ENTRY_SCHEMA},{l4_policy_activation.SWING_ENTRY_VALUE_SCHEMA}',
        )

    # 8. r33_cutover.SCOPE_PATHS (`tools/r33_cutover_switch.py`)
    for full_path in r33_cutover.SCOPE_PATHS:
        if not full_path.startswith('trading:config.'):
            continue
        rel = full_path[len('trading:config.'):]
        register(
            rel,
            tool='tools/r33_cutover_switch.py',
            mode='cutover',
            schema=r33_cutover.SCHEMA,
        )

    # 9. tools/seed_strategy_governance_kv.py (add-only standalone seed)
    for field_name, _flag in seed_gov_tool.FIELD_CLI_FLAGS:
        register(
            f'strategyGovernance.{field_name}',
            tool='tools/seed_strategy_governance_kv.py',
            mode='add_only',
        )

    return writers


def extract_ts_optional_trading_config_fields(ts_text: str) -> tuple[set[str], set[str]]:
    """Parse optional `TradingConfig` paths and `sealedExecution` keys from tradingConfig.ts."""
    match = re.search(r'export interface TradingConfig \{(.*?)\n\}', ts_text, re.S)
    if not match:
        raise RuntimeError('trading_config_interface_not_found')

    optional_paths: set[str] = set()
    stack: list[str] = []
    for raw_line in match.group(1).splitlines():
        line = raw_line.strip()
        if not line or line.startswith('//') or line.startswith('*') or line.startswith('/*'):
            continue
        if line == '}':
            if stack:
                stack.pop()
            continue
        field_match = re.match(r'^([A-Za-z0-9_]+)(\?)?:\s*(.*)$', line)
        if not field_match:
            continue
        name, opt, rest = field_match.groups()
        path = '.'.join([*stack, name])
        if opt == '?':
            optional_paths.add(path)
        if rest.endswith('{') and '}' not in rest:
            stack.append(name)

    sealed_keys: set[str] = set()
    sealed_match = re.search(
        r'const execution\s*=\s*policy\.sealedExecution\s*if\s*\(\s*execution\s*\)\s*\{\s*const keys\s*=\s*new Set\(\[(.*?)\]\)',
        ts_text,
        re.S,
    )
    if sealed_match:
        for key in re.findall(r"'([A-Za-z0-9_]+)'", sealed_match.group(1)):
            if key not in SEALED_EXECUTION_STRUCTURAL_KEYS:
                sealed_keys.add(f'l4Distribution.sealedExecution.{key}')

    return optional_paths, sealed_keys


def _split_members(body: str) -> list[str]:
    members, depth, start = [], 0, 0
    for index, char in enumerate(body):
        if char in '{[(<':
            depth += 1
        elif char in '}])' or (char == '>' and body[index - 1] != '='):
            depth -= 1
        elif char in ';,\n' and depth == 0:
            members.append(body[start:index])
            start = index + 1
    members.append(body[start:])
    return [m.strip() for m in members if m.strip()]


def extract_ts_leaf_paths(ts_text: str) -> set[str]:
    """Every leaf path of `TradingConfig`, required or optional, through interfaces of the same file."""
    text = re.sub(r'/\*.*?\*/', '', ts_text, flags=re.S)
    text = re.sub(r'(?m)(^|\s)//.*$', '', text)
    bodies: dict[str, str] = {}
    for match in re.finditer(r'(?:interface\s+(\w+)[^{=;]*|type\s+(\w+)\s*=\s*)\{', text):
        depth, end = 1, match.end()
        while depth:
            depth += {'{': 1, '}': -1}.get(text[end], 0)
            end += 1
        bodies.setdefault(match.group(1) or match.group(2), text[match.end():end - 1])
    if 'TradingConfig' not in bodies:
        raise RuntimeError('trading_config_interface_not_found')
    leaves: set[str] = set()

    def walk(body: str, prefix: str, seen: tuple[str, ...]) -> None:
        for member in _split_members(body):
            field = re.match(r'(?:readonly\s+)?(\w+)\??\s*:\s*(.*)$', member, re.S)
            if not field:
                continue
            path, kind = prefix + field.group(1), field.group(2).strip()
            kind = re.sub(r'\s*\|\s*(null|undefined)\s*$', '', kind)
            if kind.startswith('{') and kind.endswith('}'):
                walk(kind[1:-1], path + '.', seen)
            elif kind in bodies and kind not in seen:
                walk(bodies[kind], path + '.', (*seen, kind))
            else:
                leaves.add(path)

    walk(bodies['TradingConfig'], '', ('TradingConfig',))
    return leaves


def unlisted_unwritable_leaves(ts_text: str, known: set[str]) -> set[str]:
    """Leaves with no entry (own path, a parent or a child) among the audited / written / excluded paths."""
    def covered(path: str) -> bool:
        parts = path.split('.')
        audited = PARENT_AUDITED_SUBFIELDS.get('.'.join(parts[:2]))
        if audited is not None and len(parts) > 2 and path not in known:
            return parts[2] in audited
        return (any('.'.join(parts[:n]) in known for n in range(1, len(parts) + 1))
                or any(k.startswith(path + '.') for k in known))
    return {path for path in extract_ts_leaf_paths(ts_text) if not covered(path)}


def audit_trading_config_writers(
    *,
    repo: Path = REPO,
    manifest_path: Path | None = None,
    ts_path: Path | None = None,
    legacy_allowlist: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Audit all trading:config fields/switches against code-verified official write tools."""
    manifest_file = manifest_path or (repo / 'config/kv/manifest.json')
    ts_file = ts_path or (repo / 'worker/src/lib/tradingConfig.ts')
    allowlist = LEGACY_UNWRITABLE_TRADING_CONFIG_FIELDS if legacy_allowlist is None else legacy_allowlist

    manifest = json.loads(manifest_file.read_text(encoding='utf-8'))
    trading_fields: dict[str, dict[str, Any]] = manifest['keys']['trading:config']['fields']
    official_writers = discover_official_writers(repo)

    manifest_managed: dict[str, dict[str, Any]] = {}
    deprecated_fields: list[str] = []
    optuna_fields: list[str] = []
    phantom_written_by: list[dict[str, str]] = []

    for field, meta in sorted(trading_fields.items()):
        if meta.get('deprecated') is True:
            deprecated_fields.append(field)
            continue
        if meta.get('optuna') is True:
            optuna_fields.append(field)
            continue
        manifest_managed[field] = meta
        written_by = meta.get('written_by')
        if (isinstance(written_by, str)
                and ('activate_l4_policy.py' in written_by or 'seed_strategy_governance_kv.py' in written_by)
                and 'removes retired' not in written_by
                and field not in official_writers):
            phantom_written_by.append({'field': field, 'written_by': written_by})

    ts_optional, ts_sealed = extract_ts_optional_trading_config_fields(ts_file.read_text(encoding='utf-8'))

    # Expand TS optional paths: skip structural/excluded containers and skip a parent section when
    # manifest.json already enumerates its concrete child paths (e.g. circuit.layer7.*, regimePolicy.*,
    # mlTraining.*, delistingAutoSell.*).
    all_manifest_prefixes = {f.split('.')[0] for f in trading_fields} | {
        '.'.join(f.split('.')[:2]) for f in trading_fields if '.' in f
    }
    ts_only_fields: set[str] = set()
    for path in sorted(ts_optional | ts_sealed):
        if path in EXCLUDED_TS_OPTIONAL_PATHS:
            continue
        if path in trading_fields:
            continue
        if any(f.startswith(path + '.') for f in trading_fields):
            continue
        ts_only_fields.add(path)

    all_audited_fields = sorted(set(manifest_managed) | ts_only_fields)

    writable: list[dict[str, Any]] = []
    unwritable: list[dict[str, Any]] = []
    for field in all_audited_fields:
        source = 'manifest.json' if field in manifest_managed else 'tradingConfig.ts'
        if field in official_writers:
            writable.append({
                'field': field,
                'source': source,
                **official_writers[field],
            })
        else:
            unwritable.append({
                'field': field,
                'source': source,
                'legacy_known': field in allowlist,
                'reason': allowlist.get(field, 'NEW unwritable trading:config field/switch (missing official write tool)'),
            })

    unwritable_names = {item['field'] for item in unwritable}
    new_unwritable = sorted(unwritable_names - set(allowlist))
    stale_legacy = sorted(set(allowlist) - unwritable_names)

    baseline = {line.strip() for line in (repo / UNWRITABLE_BASELINE).read_text(encoding='utf-8').splitlines()
                if line.strip() and not line.startswith('#')}
    known = set(trading_fields) | set(official_writers) | set(allowlist) | {'l4Distribution', 'l4R2Learning', 'sltp_per_regime'}
    unlisted = unlisted_unwritable_leaves(ts_file.read_text(encoding='utf-8'), known)
    new_unwritable = sorted(set(new_unwritable) | {
        path for path in unlisted - baseline
        if not any(path == n or path.startswith(n + '.') for n in new_unwritable)})
    stale_baseline = sorted(baseline - unlisted)

    return {
        'passed': not new_unwritable and not stale_legacy and not stale_baseline and not phantom_written_by,
        'counts': {
            'audited': len(all_audited_fields),
            'writable': len(writable),
            'unwritable': len(unwritable),
            'new_unwritable': len(new_unwritable),
            'stale_legacy': len(stale_legacy),
            'baseline_unwritable': len(unlisted),
            'stale_baseline': len(stale_baseline),
            'phantom_written_by': len(phantom_written_by),
            'deprecated': len(deprecated_fields),
            'optuna_managed': len(optuna_fields),
        },
        'writable': writable,
        'unwritable': unwritable,
        'new_unwritable': new_unwritable,
        'stale_legacy': stale_legacy,
        'baseline_unwritable': sorted(unlisted),
        'stale_baseline': stale_baseline,
        'phantom_written_by': phantom_written_by,
        'deprecated': deprecated_fields,
        'optuna_managed': optuna_fields,
        'manifest_prefixes_seen': sorted(all_manifest_prefixes),
    }


def render_markdown(report: dict[str, Any]) -> str:
    lines = [
        '### 目前沒有正式寫入工具的 `trading:config` 設定清單',
        '',
        f"- 稽核總欄位數：**{report['counts']['audited']}**（有正式工具：**{report['counts']['writable']}**，無正式工具：**{report['counts']['unwritable']}**；另排除 deprecated {report['counts']['deprecated']} 項、Optuna {report['counts']['optuna_managed']} 項）",
        f"- CI 閘門狀態：**{'PASS' if report['passed'] else 'FAIL'}**（新增無工具開關：`{report['counts']['new_unwritable']}`，過期 legacy 條目：`{report['counts']['stale_legacy']}`，虛假 `written_by`：`{report['counts']['phantom_written_by']}`）",
        '',
        '| # | 設定路徑 (`trading:config`) | 來源 | 現況說明 |',
        '|---:|---|---|---|',
    ]
    for idx, item in enumerate(report['unwritable'], start=1):
        lines.append(f"| {idx} | `{item['field']}` | `{item['source']}` | {item['reason']} |")
    lines.extend(['', f"### 其他沒有正式工具的欄位（既有基準，{report['counts']['baseline_unwritable']} 項）", ''])
    lines.extend(f'- `{path}`' for path in report['baseline_unwritable'])
    lines.extend([
        '',
        '### 已有正式寫入工具的 `trading:config` 欄位（摘要）',
        '',
        '| 設定路徑 (`trading:config`) | 工具 | 模式 |',
        '|---|---|---|',
    ])
    for item in report['writable']:
        lines.append(f"| `{item['field']}` | `{item['tool']}` | `{item['mode']}` |")
    return '\n'.join(lines) + '\n'


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--format', choices=('text', 'markdown', 'json'), default='text')
    parser.add_argument('--check', action='store_true',
                        help='Exit non-zero if any new unwritable field, stale legacy entry, or phantom written_by is found')
    args = parser.parse_args(argv)

    report = audit_trading_config_writers()
    if args.format == 'json':
        print(json.dumps(report, ensure_ascii=False, indent=2))
    elif args.format == 'markdown':
        print(render_markdown(report), end='')
    else:
        print(f"trading:config writer audit: audited={report['counts']['audited']} "
              f"writable={report['counts']['writable']} unwritable={report['counts']['unwritable']} "
              f"new_unwritable={report['counts']['new_unwritable']} stale_legacy={report['counts']['stale_legacy']} "
              f"phantom_written_by={report['counts']['phantom_written_by']}")
        for item in report['unwritable']:
            tag = 'LEGACY' if item['legacy_known'] else 'NEW-FAIL'
            print(f"  [{tag}] {item['field']} ({item['source']}): {item['reason']}")
        for field in report['new_unwritable']:
            print(f"  [NEW-FAIL] {field}")
        for field in report['stale_baseline']:
            print(f"  [STALE-BASELINE] {field}")
        if report['stale_legacy']:
            for field in report['stale_legacy']:
                print(f"  [STALE-LEGACY] {field}")
        if report['phantom_written_by']:
            for item in report['phantom_written_by']:
                print(f"  [PHANTOM-WRITTEN-BY] {item['field']}: {item['written_by']}")

    if args.check and not report['passed']:
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
