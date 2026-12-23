"""Card #927 tests: pair-bitset-v1 encoding/decoding, cross-language golden parity,
scale budgets (638/744), allocation/sealed-execution bit-identical parity, and mutations.
"""
from __future__ import annotations

import base64
from copy import deepcopy
import hashlib
import json
from pathlib import Path

import numpy as np
import pytest

from services.l4_distribution import digest
from services.l4_distribution_runtime import PLAN_SCHEMA, PLAN_SCHEMA_V2, distribution_policy_identity, run
from services.l4_excluded_pairs import (
    PAIR_BITSET_SCHEMA,
    decode_excluded_pairs,
    decode_excluded_pairs_v2,
    encode_excluded_pairs_v2,
)
from services.l4_portfolio import allocate
from services.l4_sealed_execution import SCHEMA as SEALED_SCHEMA, seal_execution_evidence
from test_l4_opb_v2 import v2_fixture

REPO = Path(__file__).resolve().parents[2]
GOLDEN_PATH = REPO / 'worker' / 'test-fixtures' / 'l4-excluded-pairs-v2-golden.json'


def _load_golden() -> dict:
    return json.loads(GOLDEN_PATH.read_text(encoding='utf-8'))


def test_cross_language_golden_fixture_parity():
    golden = _load_golden()
    assert golden['schema_version'] == 'l4-excluded-pairs-v2-golden-v1'
    for case in golden['cases']:
        v2 = encode_excluded_pairs_v2(case['symbols'], case['expected_pairs'])
        assert v2 == case['v2'], f"encode mismatch on {case['name']}"
        decoded = decode_excluded_pairs_v2(case['v2'], case['symbols'])
        assert decoded == case['expected_pairs'], f"decode mismatch on {case['name']}"
        via_unified = decode_excluded_pairs({'excluded_pairs_v2': case['v2']}, case['symbols'])
        assert via_unified == case['expected_pairs']

    scale = golden['scale_638_40375']
    syms = scale['v2']['symbols']
    assert len(syms) == 638
    assert scale['pair_count'] == 40375
    assert scale['pair_block_utf8_bytes'] <= 40_000
    decoded_638 = decode_excluded_pairs({'excluded_pairs_v2': scale['v2']}, syms)
    assert len(decoded_638) == 40375
    assert decoded_638[:25] == scale['first_25_pairs']
    assert decoded_638[-25:] == scale['last_25_pairs']
    got_sha = hashlib.sha256(json.dumps(decoded_638, separators=(',', ':')).encode('utf-8')).hexdigest()
    assert got_sha == scale['canonical_pairs_sha256']
    reencoded = encode_excluded_pairs_v2(syms, decoded_638)
    assert reencoded == scale['v2']


def test_scale_budgets_638_all_pairs_and_744_half_pairs():
    # SPEC §5.2: 638 symbols, 100% pairs excluded (203,203 pairs)
    syms_638 = [f'{1000 + i:04d}' for i in range(638)]
    all_pairs_638 = [[syms_638[i], syms_638[j]] for i in range(637) for j in range(i + 1, 638)]
    assert len(all_pairs_638) == 203_203
    v2_all = encode_excluded_pairs_v2(syms_638, all_pairs_638)
    v2_all_bytes = len(json.dumps(v2_all, separators=(',', ':')).encode('utf-8'))
    assert v2_all['pair_count'] == 203_203
    assert v2_all_bytes <= 40_000
    assert decode_excluded_pairs({'excluded_pairs_v2': v2_all}, syms_638) == all_pairs_638

    # SPEC §5.3: 744 symbols (max since 9/29), 50% excluded pairs (138,198 pairs)
    syms_744 = [f'{1000 + i:04d}' for i in range(744)]
    total_744 = 744 * 743 // 2  # 276,396
    half_pairs_744 = []
    idx = 0
    for i in range(743):
        for j in range(i + 1, 744):
            if (idx & 1) == 0:
                half_pairs_744.append([syms_744[i], syms_744[j]])
            idx += 1
    assert len(half_pairs_744) == total_744 // 2 == 138_198
    v2_744 = encode_excluded_pairs_v2(syms_744, half_pairs_744)
    v2_744_bytes = len(json.dumps(v2_744, separators=(',', ':')).encode('utf-8'))
    assert v2_744['pair_count'] == 138_198
    assert v2_744_bytes <= 55_000
    assert decode_excluded_pairs({'excluded_pairs_v2': v2_744}, syms_744) == half_pairs_744


def test_allocate_and_sealed_execution_bit_identical_between_legacy_and_v2():
    symbols = ['3374', '2327', '2330', '2454']
    pairs = [['3374', '2327'], ['2330', '2454']]
    args = dict(
        symbols=symbols,
        expected_gross=[0.01595809, 0.03042264, 0.025, 0.022],
        covariance=np.eye(4) * 0.0004,
        current_weights=[0.1, 0.0, 0.0, 0.0],
        exposure_cap=0.45,
        name_cap=0.125,
        min_weight=0.03,
        max_positions=5,
        buy_cost=0.001425,
        sell_cost=0.004425,
        risk_aversion=2.0,
        excluded_pairs=pairs,
    )
    res_v2 = allocate(**args)
    c = res_v2['constraints']
    assert 'excluded_pairs' not in c
    assert 'excluded_pairs_v2' in c
    assert c['excluded_pairs_v2']['schema'] == PAIR_BITSET_SCHEMA
    assert c['excluded_pairs_v2']['symbols'] == sorted(symbols)
    assert c['excluded_pairs_v2']['pair_count'] == 2
    assert {tuple(sorted(p)) for p in decode_excluded_pairs(c, symbols)} == {('2327', '3374'), ('2330', '2454')}

    # Legacy result with old `excluded_pairs` field replays identically through seal_execution_evidence
    res_legacy = deepcopy(res_v2)
    del res_legacy['constraints']['excluded_pairs_v2']
    res_legacy['constraints']['excluded_pairs'] = pairs

    cfg = {'schema_version': SEALED_SCHEMA, 'rotation_mode': 'selected_ready_or_filled', 'expiry': 'retain_until_next_seal'}
    sealed_v2 = seal_execution_evidence(
        cfg, symbols, args['current_weights'], args['expected_gross'], args['covariance'],
        {**res_v2, '_buy_cost': args['buy_cost'], '_sell_cost': args['sell_cost']}, 1e6, np.zeros(4),
    )
    sealed_legacy = seal_execution_evidence(
        cfg, symbols, args['current_weights'], args['expected_gross'], args['covariance'],
        {**res_legacy, '_buy_cost': args['buy_cost'], '_sell_cost': args['sell_cost']}, 1e6, np.zeros(4),
    )
    assert sealed_v2 == sealed_legacy


def test_runtime_emits_plan_schema_v2_without_changing_policy_identity():
    recs, policy, history = v2_fixture()
    l3_id = policy['artifact']['l3_identity']
    # Policy identity stays anchored to PLAN_SCHEMA ('l4-portfolio-plan-v1')
    pid = distribution_policy_identity(policy, l3_id)
    out = run(recs, policy, return_history=history)
    plan = out[0]['_l4_portfolio_plan']
    assert plan['schema_version'] == PLAN_SCHEMA_V2
    assert PLAN_SCHEMA == 'l4-portfolio-plan-v1'
    assert plan['policy_identity'] == pid
    assert 'excluded_pairs' not in plan['constraints']
    assert plan['constraints']['excluded_pairs_v2']['schema'] == PAIR_BITSET_SCHEMA
    assert plan['constraints']['excluded_pairs_v2']['symbols'] == sorted(plan['targets'].keys())
    # Old Worker (d4779e289) checks `plan.schema_version !== 'l4-portfolio-plan-v1'` -> fails closed!
    assert plan['schema_version'] != 'l4-portfolio-plan-v1'


def test_validation_rejects_dual_fields_and_corrupted_v2():
    syms = ['A', 'B', 'C', 'D']
    v2 = encode_excluded_pairs_v2(syms, [['A', 'B'], ['C', 'D']])

    # Both fields present -> MUST reject
    with pytest.raises(ValueError, match='l4_excluded_pair_invalid'):
        decode_excluded_pairs({'excluded_pairs': [['A', 'B']], 'excluded_pairs_v2': v2}, syms)
    with pytest.raises(ValueError, match='l4_excluded_pair_invalid'):
        decode_excluded_pairs({'excluded_pairs': [], 'excluded_pairs_v2': v2}, syms)

    # Unknown excluded_pairs_v3 -> MUST reject
    with pytest.raises(ValueError, match='l4_excluded_pair_invalid'):
        decode_excluded_pairs({'excluded_pairs_v3': v2}, syms)

    # Wrong schema / extra key / missing key
    for bad in [
        {**v2, 'schema': 'pair-bitset-v2'},
        {**v2, 'extra': 1},
        {k: v for k, v in v2.items() if k != 'bits'},
        {**v2, 'pair_count': 1},
        {**v2, 'pair_count': 3},
        {**v2, 'pair_count': True},
        {**v2, 'symbols': ['B', 'A', 'C', 'D']},  # unsorted
        {**v2, 'symbols': ['A', 'B', 'C']},  # missing D vs targets
        {**v2, 'bits': ''},  # truncated
        {**v2, 'bits': v2['bits'] + 'AA=='},  # wrong byte length
        {**v2, 'bits': base64.b64encode(bytes([0b11100001])).decode('ascii')},  # trailing unused bits non-zero
    ]:
        with pytest.raises(ValueError, match='l4_excluded_pair_invalid'):
            decode_excluded_pairs({'excluded_pairs_v2': bad}, syms)


def test_mutations_killed_python():
    """Explicit SPEC §5.5 mutations verified red on Python side."""
    syms = ['A', 'B', 'C', 'D', 'E']  # N=5, M=10 bits, 2 bytes
    pairs = [['A', 'B'], ['B', 'E'], ['D', 'E']]  # bits 0, 6, 9 -> bytes 0x41, 0x02
    v2 = encode_excluded_pairs_v2(syms, pairs)

    # M1: bits missing 1 bit (drop bit 9 -> raw byte 1 becomes 0x00 while pair_count stays 3)
    raw = bytearray(base64.b64decode(v2['bits']))
    raw[1] &= ~(1 << 1)
    m1 = {**v2, 'bits': base64.b64encode(bytes(raw)).decode('ascii')}
    with pytest.raises(ValueError, match='l4_excluded_pair_invalid'):
        decode_excluded_pairs({'excluded_pairs_v2': m1}, syms)

    # M2: i/j swapped in encoding (passing reversed pair ['B','A'] without canonicalizing i < j,
    # or using column-major j*(j-1)//2 + i instead of row-major upper triangle) fails golden parity!
    def buggy_swapped_bit_index(n: int, i: int, j: int) -> int:
        return j * n - (j * (j + 1)) // 2 + (i - j - 1)

    assert buggy_swapped_bit_index(5, 0, 1) == 2  # corrupts bit 2 ('A','D') instead of bit 0 ('A','B')
    assert encode_excluded_pairs_v2(syms, [['B', 'A']]) == encode_excluded_pairs_v2(syms, [['A', 'B']])
    assert encode_excluded_pairs_v2(syms, [['B', 'A']])['bits'] != encode_excluded_pairs_v2(syms, [['A', 'D']])['bits']

    # M3: symbols order different -> rejected by decoder
    m3 = {**v2, 'symbols': list(reversed(syms))}
    with pytest.raises(ValueError, match='l4_excluded_pair_invalid'):
        decode_excluded_pairs({'excluded_pairs_v2': m3}, syms)

    # M4: reader ignoring excluded_pairs_v2 would wrongly mark infeasible correlated portfolio as feasible
    res = allocate(
        symbols=['3374', '2327'],
        expected_gross=[0.02, 0.03],
        covariance=np.eye(2) * 0.0004,
        current_weights=[0.0, 0.0],
        exposure_cap=0.5,
        name_cap=0.2,
        min_weight=0.03,
        max_positions=5,
        buy_cost=0.001,
        sell_cost=0.004,
        excluded_pairs=[['3374', '2327']],
    )
    # Force an infeasible scenario where both 3374 & 2327 are held simultaneously from 0 current weight
    bad_res = deepcopy(res)
    bad_res['weights'] = {'3374': 0.1, '2327': 0.1}
    cfg = {'schema_version': SEALED_SCHEMA, 'rotation_mode': 'selected_ready_or_filled', 'expiry': 'retain_until_next_seal'}
    sealed = seal_execution_evidence(
        cfg, ['3374', '2327'], [0.0, 0.0], [0.02, 0.03], np.eye(2) * 0.0004,
        {**bad_res, '_buy_cost': 0.001, '_sell_cost': 0.004}, 1e6, np.zeros(2),
    )
    # With v2 decoded, ideal_targets (both 0.1 from 0.0) MUST be feasible=False!
    assert sealed['decision_comparisons']['ideal_targets']['feasible'] is False
    # If v2 were ignored (empty constraints), ideal_targets would be feasible=True (proving M4 flips assertion!)
    no_pair_res = deepcopy(bad_res)
    del no_pair_res['constraints']['excluded_pairs_v2']
    sealed_no_pair = seal_execution_evidence(
        cfg, ['3374', '2327'], [0.0, 0.0], [0.02, 0.03], np.eye(2) * 0.0004,
        {**no_pair_res, '_buy_cost': 0.001, '_sell_cost': 0.004}, 1e6, np.zeros(2),
    )
    assert sealed_no_pair['decision_comparisons']['ideal_targets']['feasible'] is True

    # M6: both excluded_pairs and excluded_pairs_v2 present -> rejected by seal_execution_evidence
    both_res = deepcopy(res)
    both_res['constraints']['excluded_pairs'] = [['3374', '2327']]
    with pytest.raises(ValueError, match='l4_excluded_pair_invalid'):
        seal_execution_evidence(
            cfg, ['3374', '2327'], [0.0, 0.0], [0.02, 0.03], np.eye(2) * 0.0004,
            {**both_res, '_buy_cost': 0.001, '_sell_cost': 0.004}, 1e6, np.zeros(2),
        )


def test_correlated_exit_buy_pairing_works_identically_on_excluded_pairs_v2():
    """F1 (PR #848 + Card #927): 2412->3045 correlated exit-buy pairing works identically on v2 bitset."""
    symbols = ['2412', '2880', '3045']
    current = [0.12, 0.0, 0.0]
    targets = {'2412': 0.0, '2880': 0.10, '3045': 0.05}
    # 2880 has higher E-hat than 3045, so without excluded_pairs pairing 2412 would bind 2880 first;
    # with correlated pairing (2412 <-> 3045), 2412 MUST bind 3045 first and spill remainder to 2880.
    mu = [0.004, 0.030, 0.022]
    nav = 952_130.0
    base_result = {
        'weights': targets,
        'constraints': {
            'exposure_cap': 0.90,
            'name_cap': 0.25,
            'min_weight': 0.03,
            'max_positions': 5,
        },
        'utility_parameters': {'alpha_strength': 1.0, 'risk_aversion': 2.0, 'l2_penalty': 0.0, 'turnover_penalty': 0.0},
        '_buy_cost': 0.001425,
        '_sell_cost': 0.004425,
    }
    res_v1 = deepcopy(base_result)
    res_v1['constraints']['excluded_pairs'] = [['2412', '3045']]
    res_v2 = deepcopy(base_result)
    res_v2['constraints']['excluded_pairs_v2'] = encode_excluded_pairs_v2(symbols, [['2412', '3045']])
    assert 'excluded_pairs' not in res_v2['constraints']

    cfg = {'schema_version': SEALED_SCHEMA, 'rotation_mode': 'selected_ready_or_filled', 'expiry': 'retain_until_next_seal'}
    saved_v1 = seal_execution_evidence(cfg, symbols, current, mu, np.eye(3) * 0.0004, res_v1, nav, np.zeros(3))
    saved_v2 = seal_execution_evidence(cfg, symbols, current, mu, np.eye(3) * 0.0004, res_v2, nav, np.zeros(3))

    assert saved_v2 == saved_v1
    credits_v2 = saved_v2['exit_rules']['2412']['credits']
    assert [c['symbol'] for c in credits_v2] == ['3045', '2880']


def _scan_direct_excluded_pairs_reads(rel_path: str, source: str) -> list[str]:
    """Return list of offending `rel_path:line:text` hits that directly read legacy `excluded_pairs`."""
    import io
    import re
    import tokenize

    CODEC_FILES = {
        'ml-controller/services/l4_excluded_pairs.py',
        'worker/src/lib/l4ExcludedPairs.ts',
    }
    if rel_path in CODEC_FILES:
        return []

    hits: list[str] = []
    if rel_path.endswith('.py'):
        # Detect direct dict/attr reads like .get('excluded_pairs'), ['excluded_pairs'], .excluded_pairs
        direct_read_re = re.compile(
            r"""(?:\.\s*get\s*\(\s*['"]excluded_pairs['"]|\[\s*['"]excluded_pairs['"]\s*\]|\.\s*excluded_pairs\b|['"]excluded_pairs['"]\s+in\b)"""
        )
        PARAM_WHITELIST = {
            'ml-controller/services/l4_portfolio.py',
            'ml-controller/services/l4_distribution_runtime.py',
        }
        tokens = list(tokenize.generate_tokens(io.StringIO(source).readline))
        # Strip comments and standalone docstring literals by reconstructing non-comment code lines
        code_lines: dict[int, list[str]] = {}
        prev_type = tokenize.INDENT
        for tok in tokens:
            if tok.type == tokenize.COMMENT:
                continue
            if tok.type == tokenize.STRING and prev_type in (tokenize.INDENT, tokenize.NEWLINE, tokenize.NL, tokenize.ENCODING):
                prev_type = tok.type
                continue
            code_lines.setdefault(tok.start[0], []).append(tok.string)
            if tok.type not in (tokenize.NL,):
                prev_type = tok.type
        for lineno, parts in sorted(code_lines.items()):
            line = ' '.join(parts)
            if direct_read_re.search(line):
                hits.append(f'{rel_path}:{lineno}: {line.strip()}')
            elif rel_path not in PARAM_WHITELIST and re.search(r'\bexcluded_pairs\b', line):
                hits.append(f'{rel_path}:{lineno}: {line.strip()}')
    else:
        # Strip /* ... */ and // ... comments from TS/JS
        cleaned = re.sub(r'/\*.*?\*/', lambda m: '\n' * m.group(0).count('\n'), source, flags=re.S)
        cleaned = re.sub(r'//[^\n]*', '', cleaned)
        direct_ts_re = re.compile(
            r"""(?:\??\.\s*excluded_pairs\b|\[\s*['"]excluded_pairs['"]\s*\])"""
        )
        # In l4PortfolioPlan.ts ONLY the type definition (`excluded_pairs?:`) and v2 mutual-exclusion guard
        # (`Object.hasOwn(c, 'excluded_pairs')`) are permitted; direct value reads are still forbidden.
        for lineno, line in enumerate(cleaned.splitlines(), 1):
            if rel_path == 'worker/src/lib/l4PortfolioPlan.ts':
                if re.search(r'^\s*membership_groups\?:.*excluded_pairs\?:', line):
                    continue
                if "Object.hasOwn(c, 'excluded_pairs')" in line and 'c.excluded_pairs !== undefined' in line:
                    continue
            if direct_ts_re.search(line) or re.search(r'\bexcluded_pairs\b', line):
                hits.append(f'{rel_path}:{lineno}: {line.strip()}')
    return hits


def test_contract_no_direct_excluded_pairs_reads_outside_codecs():
    """F1 contract test: any direct read of `excluded_pairs` outside the two codec files MUST fail."""
    # Self-test: prove the scanner catches both PR #848 direct-read patterns
    assert _scan_direct_excluded_pairs_reads(
        'ml-controller/services/l4_sealed_execution.py',
        "for pair in c.get('excluded_pairs') or []:\n    pass\n",
    ), 'scanner must catch Python c.get("excluded_pairs")'
    assert _scan_direct_excluded_pairs_reads(
        'worker/src/lib/l4CorrelatedExitGuard.ts',
        'for (const pair of plan.constraints?.excluded_pairs ?? []) {}\n',
    ), 'scanner must catch TS plan.constraints?.excluded_pairs'
    assert _scan_direct_excluded_pairs_reads(
        'ml-controller/services/l4_portfolio.py',
        "x = c.get('excluded_pairs')\n",
    ), 'even parameter-whitelisted files must fail on direct dict reads'

    scan_roots = [
        ('ml-controller/services', ('.py',)),
        ('worker/src', ('.ts', '.tsx')),
        ('frontend/src', ('.ts', '.tsx')),
        ('tools', ('.py', '.ts', '.mjs', '.cjs')),
    ]
    violations: list[str] = []
    for root_rel, exts in scan_roots:
        root_dir = REPO / root_rel
        if not root_dir.exists():
            continue
        for path in sorted(root_dir.rglob('*')):
            if not path.is_file() or path.suffix not in exts:
                continue
            name = path.name
            if '.test.' in name or '.testSupport.' in name:
                continue
            rel = path.relative_to(REPO).as_posix()
            violations.extend(_scan_direct_excluded_pairs_reads(rel, path.read_text(encoding='utf-8')))

    assert violations == [], (
        'Direct legacy `excluded_pairs` reads found outside codec files (must use decode_excluded_pairs / decodeExcludedPairs):\n'
        + '\n'.join(violations)
    )
