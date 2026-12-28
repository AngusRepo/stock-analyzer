"""Compact upper-triangle bitset encoding/decoding for L4 excluded_pairs (Card #927).

Format (`pair-bitset-v1`):
  {
    "schema": "pair-bitset-v1",
    "symbols": [...],       # strictly ascending codepoint order; exact set of targets
    "pair_count": int,      # exact popcount of set bits in `bits`
    "bits": "<base64>"      # canonical standard RFC 4648 base64 of ceil(N*(N-1)/2 / 8) bytes
  }

Bit indexing for 0 <= i < j < N (row-major upper triangle, LSB-first within each byte):
  k = i * N - (i * (i + 1)) // 2 + (j - i - 1)
  byte_idx = k >> 3
  bit_mask = 1 << (k & 7)
Trailing unused bits in the final byte (bit index >= N*(N-1)//2) MUST be 0.
"""
from __future__ import annotations

import base64
import binascii
from typing import Any, Iterable, Sequence

PAIR_BITSET_SCHEMA = 'pair-bitset-v1'
_V2_KEYS = frozenset({'schema', 'symbols', 'pair_count', 'bits'})


def _pair_bit_index(n: int, i: int, j: int) -> int:
    return i * n - (i * (i + 1)) // 2 + (j - i - 1)


def _validate_sorted_symbols(raw: Any, target_symbols: Sequence[str] | None = None) -> list[str]:
    if not isinstance(raw, list) or any(not isinstance(s, str) or not s for s in raw):
        raise ValueError('l4_excluded_pair_invalid')
    for idx in range(1, len(raw)):
        if not (raw[idx - 1] < raw[idx]):
            raise ValueError('l4_excluded_pair_invalid')
    if target_symbols is not None:
        expected = sorted(target_symbols)
        if len(expected) != len(set(expected)) or raw != expected:
            raise ValueError('l4_excluded_pair_invalid')
    return raw


def encode_excluded_pairs_v2(symbols: Sequence[str], excluded_pairs: Iterable[Sequence[str]]) -> dict[str, Any]:
    if any(not isinstance(s, str) or not s for s in symbols):
        raise ValueError('l4_excluded_pair_invalid')
    sorted_syms = sorted(symbols)
    if len(sorted_syms) != len(set(sorted_syms)):
        raise ValueError('l4_excluded_pair_invalid')
    sym_idx = {s: idx for idx, s in enumerate(sorted_syms)}
    n = len(sorted_syms)
    total_bits = n * (n - 1) // 2
    buf = bytearray((total_bits + 7) // 8)
    pair_count = 0
    for pair in excluded_pairs:
        if (not isinstance(pair, (list, tuple)) or len(pair) != 2
                or not isinstance(pair[0], str) or not isinstance(pair[1], str)
                or pair[0] == pair[1] or pair[0] not in sym_idx or pair[1] not in sym_idx):
            raise ValueError('l4_excluded_pair_invalid')
        a, b = sym_idx[pair[0]], sym_idx[pair[1]]
        i, j = (a, b) if a < b else (b, a)
        bit = _pair_bit_index(n, i, j)
        mask = 1 << (bit & 7)
        byte_idx = bit >> 3
        if not (buf[byte_idx] & mask):
            buf[byte_idx] |= mask
            pair_count += 1
    bits = base64.b64encode(bytes(buf)).decode('ascii') if buf else ''
    return {
        'schema': PAIR_BITSET_SCHEMA,
        'symbols': sorted_syms,
        'pair_count': pair_count,
        'bits': bits,
    }


def decode_excluded_pairs_v2(v2: Any, target_symbols: Sequence[str] | None = None) -> list[list[str]]:
    if not isinstance(v2, dict) or set(v2.keys()) != _V2_KEYS:
        raise ValueError('l4_excluded_pair_invalid')
    if v2.get('schema') != PAIR_BITSET_SCHEMA:
        raise ValueError('l4_excluded_pair_invalid')
    symbols = _validate_sorted_symbols(v2.get('symbols'), target_symbols)
    pair_count = v2.get('pair_count')
    bits = v2.get('bits')
    if type(pair_count) is not int or pair_count < 0 or not isinstance(bits, str):
        raise ValueError('l4_excluded_pair_invalid')
    n = len(symbols)
    total_bits = n * (n - 1) // 2
    expected_bytes = (total_bits + 7) // 8
    if pair_count > total_bits:
        raise ValueError('l4_excluded_pair_invalid')
    if expected_bytes == 0:
        if bits != '' or pair_count != 0:
            raise ValueError('l4_excluded_pair_invalid')
        return []
    if not bits or not bits.isascii():
        raise ValueError('l4_excluded_pair_invalid')
    try:
        raw = base64.b64decode(bits, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise ValueError('l4_excluded_pair_invalid') from exc
    if len(raw) != expected_bytes or base64.b64encode(raw).decode('ascii') != bits:
        raise ValueError('l4_excluded_pair_invalid')
    rem = total_bits & 7
    if rem and (raw[-1] >> rem) != 0:
        raise ValueError('l4_excluded_pair_invalid')
    popcount = sum(b.bit_count() for b in raw)
    if popcount != pair_count:
        raise ValueError('l4_excluded_pair_invalid')
    pairs: list[list[str]] = []
    if pair_count == 0:
        return pairs
    # Walk rows i = 0..n-2 using row start offset to jump directly over zero bytes/bits.
    bit_offset = 0
    for i in range(n - 1):
        row_len = n - 1 - i
        row_end = bit_offset + row_len
        sym_i = symbols[i]
        byte_idx = bit_offset >> 3
        end_byte = (row_end - 1) >> 3
        while byte_idx <= end_byte:
            b = raw[byte_idx]
            if b:
                base_bit = byte_idx << 3
                if base_bit < bit_offset:
                    b &= ~((1 << (bit_offset - base_bit)) - 1) & 0xFF
                if base_bit + 8 > row_end:
                    b &= (1 << (row_end - base_bit)) - 1
                while b:
                    lsb = b & -b
                    k = base_bit + (lsb.bit_length() - 1)
                    j = i + 1 + (k - bit_offset)
                    pairs.append([sym_i, symbols[j]])
                    b ^= lsb
            byte_idx += 1
        bit_offset = row_end
    return pairs


def decode_excluded_pairs(constraints: Any, target_symbols: Sequence[str]) -> list[list[str]]:
    """Single shared Python decoder for both legacy `excluded_pairs` and `excluded_pairs_v2`.

    Rejects plans where both fields exist, unknown `excluded_pairs_v*` keys exist,
    or either format violates schema / symbol-set / popcount invariants.
    """
    if not isinstance(constraints, dict):
        raise ValueError('l4_excluded_pair_invalid')
    has_v1 = 'excluded_pairs' in constraints
    has_v2 = 'excluded_pairs_v2' in constraints
    for key in constraints:
        if isinstance(key, str) and key.startswith('excluded_pairs_') and key != 'excluded_pairs_v2':
            raise ValueError('l4_excluded_pair_invalid')
    if has_v1 and has_v2:
        raise ValueError('l4_excluded_pair_invalid')
    if has_v2:
        return decode_excluded_pairs_v2(constraints['excluded_pairs_v2'], target_symbols)
    if has_v1:
        raw_pairs = constraints['excluded_pairs']
        if not isinstance(raw_pairs, list):
            raise ValueError('l4_excluded_pair_invalid')
        target_set = set(target_symbols)
        result: list[list[str]] = []
        for pair in raw_pairs:
            if (not isinstance(pair, (list, tuple)) or len(pair) != 2
                    or not isinstance(pair[0], str) or not isinstance(pair[1], str)
                    or pair[0] == pair[1] or pair[0] not in target_set or pair[1] not in target_set):
                raise ValueError('l4_excluded_pair_invalid')
            result.append([pair[0], pair[1]])
        return result
    return []
