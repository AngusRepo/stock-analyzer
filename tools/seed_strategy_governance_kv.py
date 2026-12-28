"""Standalone add-only KV seed CLI for `trading:config.strategyGovernance` (board#551).

Intentionally standalone (NOT wired into `tools/activate_l4_policy.py` Paper grant chain):
- `trading:config.strategyGovernance` is deliberately excluded from `tradingConfig.ts:mergeConfig`,
  so adding it to raw KV leaves Worker merged config (`GET /api/admin/config?fresh=1`) and
  Paper grant identity 100% unchanged.
- Schema keys and min/max bounds are parsed directly from
  `worker/src/lib/strategyGovernanceConfig.ts` (single source of truth; zero hardcoded defaults).
- Strictly add-only: refuses if `strategyGovernance` (or any target sub-field) already exists.
- Strictly validates all 5 required integers against exact bounds (rejects bool/float/NaN/missing/extra).
- Preserves every other `trading:config` field byte-for-byte in the serialized JSON payload.
- Defaults to dry-run (`cloud_writes: 0`); requires explicit `--execute` to write KV or output file.
- Never prints raw `trading:config` contents to stdout/stderr.

Usage (dry-run default — live KV):
  python3 tools/seed_strategy_governance_kv.py \
    --min-evaluable-decisions 30 \
    --min-reward-samples 30 \
    --min-mature-dates 10 \
    --min-active-strategies 6 \
    --max-monthly-roster-changes 4

Usage (execute live KV write after Wei go, saving 0600 backup/candidate files for GCS + digest):
  python3 tools/seed_strategy_governance_kv.py \
    --min-evaluable-decisions 30 \
    --min-reward-samples 30 \
    --min-mature-dates 10 \
    --min-active-strategies 6 \
    --max-monthly-roster-changes 4 \
    --out-dir /path/to/private/scratch \
    --execute

Usage (offline file mode — dry-run default; add --execute to write --output-file):
  python3 tools/seed_strategy_governance_kv.py \
    --input-file /path/to/before.json \
    --output-file /path/to/after.json \
    --min-evaluable-decisions 30 \
    --min-reward-samples 30 \
    --min-mature-dates 10 \
    --min-active-strategies 6 \
    --max-monthly-roster-changes 4 \
    [--execute]
"""
from __future__ import annotations

import argparse
from collections import OrderedDict
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sys
import time
from typing import Any, Callable
from urllib.parse import quote

REPO = Path(__file__).resolve().parents[1]
TS_SOURCE = REPO / 'worker' / 'src' / 'lib' / 'strategyGovernanceConfig.ts'
TRADING_CONFIG_KV_KEY = 'trading:config'
STRATEGY_GOVERNANCE_KEY = 'strategyGovernance'

KV_READBACK_WINDOW_SECONDS = 90.0
KV_READBACK_INTERVAL_SECONDS = 5.0
WORKER_READ_ATTEMPTS = 3
WORKER_READ_TIMEOUT_SECONDS = 30.0
WORKER_RETRY_STATUS = frozenset({429, 500, 502, 503, 504})
WORKER_RETRY_PAUSE_SECONDS = (3.0, 6.0)

FIELD_CLI_FLAGS: tuple[tuple[str, str], ...] = (
    ('minEvaluableDecisions', '--min-evaluable-decisions'),
    ('minRewardSamples', '--min-reward-samples'),
    ('minMatureDates', '--min-mature-dates'),
    ('minActiveStrategies', '--min-active-strategies'),
    ('maxMonthlyRosterChanges', '--max-monthly-roster-changes'),
)

_STRICT_INT_RE = re.compile(r'^-?[0-9]+$')


def load_field_bounds(source: Path = TS_SOURCE) -> OrderedDict[str, tuple[int, int]]:
    """Parse STRATEGY_GOVERNANCE_ALLOWED_KEYS and STRATEGY_GOVERNANCE_FIELD_BOUNDS from TS source.

    Fails closed if the source is unreadable or keys/bounds are missing or inconsistent.
    """
    try:
        text = source.read_text(encoding='utf-8')
    except OSError as exc:
        raise RuntimeError(f'strategy_governance_bounds_unreadable:{exc}') from exc

    keys_match = re.search(
        r'export const STRATEGY_GOVERNANCE_ALLOWED_KEYS\s*=\s*\[(.*?)\]\s*as const',
        text,
        re.S,
    )
    keys = re.findall(r"'([A-Za-z0-9_]+)'", keys_match.group(1)) if keys_match else []
    if not keys or len(keys) != len(set(keys)):
        raise RuntimeError('strategy_governance_bounds_unreadable:STRATEGY_GOVERNANCE_ALLOWED_KEYS')

    bounds_start = re.search(
        r'export const STRATEGY_GOVERNANCE_FIELD_BOUNDS\b.*?=\s*Object\.freeze\(\{',
        text,
        re.S,
    )
    if not bounds_start:
        raise RuntimeError('strategy_governance_bounds_unreadable:STRATEGY_GOVERNANCE_FIELD_BOUNDS')

    body_start = bounds_start.end()
    depth = 1
    pos = body_start
    while pos < len(text) and depth > 0:
        ch = text[pos]
        if ch == '{':
            depth += 1
        elif ch == '}':
            depth -= 1
        pos += 1
    if depth != 0:
        raise RuntimeError('strategy_governance_bounds_unreadable:STRATEGY_GOVERNANCE_FIELD_BOUNDS')
    bounds_body = text[body_start:pos - 1]

    parsed: dict[str, tuple[int, int]] = {}
    for entry in re.finditer(
        r'([A-Za-z0-9_]+)\s*:\s*Object\.freeze\(\s*\{\s*min\s*:\s*(-?[0-9]+)\s*,\s*max\s*:\s*(-?[0-9]+)\s*,?\s*\}\s*\)',
        bounds_body,
    ):
        field = entry.group(1)
        lo, hi = int(entry.group(2)), int(entry.group(3))
        if field in parsed or lo > hi:
            raise RuntimeError(f'strategy_governance_bounds_invalid:{field}')
        parsed[field] = (lo, hi)

    if set(parsed.keys()) != set(keys):
        raise RuntimeError('strategy_governance_bounds_key_mismatch')

    ordered: OrderedDict[str, tuple[int, int]] = OrderedDict()
    for key in keys:
        ordered[key] = parsed[key]
    return ordered


def parse_strict_int(raw: str, field_name: str) -> int:
    """Parse a strict base-10 integer CLI string (rejects floats, bools, NaN, whitespace, underscores)."""
    if not isinstance(raw, str) or not _STRICT_INT_RE.fullmatch(raw):
        raise ValueError(f'strategy_governance_invalid_integer:{field_name}:{raw!r}')
    return int(raw, 10)


def validate_strategy_governance_block(
    raw: Any,
    *,
    bounds: OrderedDict[str, tuple[int, int]] | None = None,
) -> dict[str, int]:
    """Strictly validate a `strategyGovernance` block against TypeScript bounds.

    Rejects non-dict, missing keys, unknown keys, booleans, floats/NaN/Inf, strings, None,
    and out-of-range integers.
    """
    resolved_bounds = bounds if bounds is not None else load_field_bounds()
    if not isinstance(raw, dict):
        raise ValueError('strategy_governance_config_invalid:strategyGovernance')

    allowed = set(resolved_bounds.keys())
    for key in sorted(raw.keys(), key=str):
        if not isinstance(key, str) or key not in allowed:
            raise ValueError(f'strategy_governance_config_invalid:{key}')

    validated: dict[str, int] = {}
    for field, (lo, hi) in resolved_bounds.items():
        if field not in raw:
            raise ValueError(f'strategy_governance_config_invalid:{field}')
        value = raw[field]
        # Reject bool explicitly because isinstance(True, int) is True in Python.
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f'strategy_governance_config_invalid:{field}')
        if value < lo or value > hi:
            raise ValueError(f'strategy_governance_config_out_of_range:{field}:{value}:[{lo},{hi}]')
        validated[field] = value

    return validated


def _reject_duplicate_keys_pairs_hook(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f'duplicate_json_key:{key}')
        obj[key] = value
    return obj


def _reject_non_finite_constant(token: str) -> Any:
    raise ValueError(f'invalid_json_constant:{token}')


def parse_json_object_no_duplicates(raw_text: str, *, context: str) -> dict[str, Any]:
    """Parse a JSON object string while rejecting duplicate keys, NaN/Infinity, and non-object values."""
    if not isinstance(raw_text, str) or not raw_text.strip():
        raise ValueError(f'{context}_empty_or_invalid_json')
    try:
        parsed = json.loads(
            raw_text,
            object_pairs_hook=_reject_duplicate_keys_pairs_hook,
            parse_constant=_reject_non_finite_constant,
        )
    except ValueError as exc:
        raise ValueError(f'{context}_invalid_json:{exc}') from exc
    if not isinstance(parsed, dict):
        raise ValueError(f'{context}_not_json_object')
    return parsed


def strict_json_equal(left: Any, right: Any) -> bool:
    """Deep JSON equality that distinguishes bool vs int and int vs float, and rejects NaN."""
    if type(left) is not type(right):
        return False
    if isinstance(left, float):
        if math.isnan(left) or math.isnan(right):
            return False
        return left == right
    if isinstance(left, dict):
        if left.keys() != right.keys():
            return False
        return all(strict_json_equal(left[k], right[k]) for k in left)
    if isinstance(left, list):
        if len(left) != len(right):
            return False
        return all(strict_json_equal(a, b) for a, b in zip(left, right))
    return left == right


def canonical_json_bytes(value: Any) -> bytes:
    """Deterministic UTF-8 canonical JSON bytes (sorted keys, no whitespace, strict finite numbers)."""
    return json.dumps(
        value,
        sort_keys=True,
        separators=(',', ':'),
        ensure_ascii=False,
        allow_nan=False,
    ).encode('utf-8')


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def canonical_sha256(value: Any) -> str:
    return sha256_bytes(canonical_json_bytes(value))


def build_seeded_trading_config_raw(
    raw_text: str,
    governance_block: dict[str, Any],
    *,
    bounds: OrderedDict[str, tuple[int, int]] | None = None,
) -> tuple[dict[str, Any], dict[str, Any], str]:
    """Add `strategyGovernance` to raw `trading:config` JSON text without mutating any other field.

    - Strictly validates `governance_block` against TypeScript bounds.
    - Rejects if `strategyGovernance` already exists (regardless of value: object, partial, null, etc.).
    - Splices the new top-level block right before the closing `}` of `raw_text` so every existing
      key/value substring in `trading:config` remains byte-for-byte identical.
    - Re-parses and asserts strict equality + key order of all existing fields.
    """
    validated = validate_strategy_governance_block(governance_block, bounds=bounds)
    before_obj = parse_json_object_no_duplicates(raw_text, context='trading_config')

    if STRATEGY_GOVERNANCE_KEY in before_obj:
        raise RuntimeError('strategy_governance_already_exists')

    # Guard against partial/misplaced sub-fields accidentally living at top-level or nested check.
    # (Top-level key presence already catches full, partial, empty {}, null, or malformed values.)
    block_json = json.dumps(validated, separators=(',', ':'), ensure_ascii=False, allow_nan=False)

    trailing_newline = '\n' if raw_text.endswith('\n') else ''
    stripped_right = raw_text.rstrip()
    if not stripped_right.endswith('}'):
        raise ValueError('trading_config_invalid_closing_brace')

    if len(before_obj) == 0:
        after_raw_text = f'{{"{STRATEGY_GOVERNANCE_KEY}":{block_json}}}{trailing_newline}'
    else:
        prefix = stripped_right[:-1]
        after_raw_text = f'{prefix},"{STRATEGY_GOVERNANCE_KEY}":{block_json}}}{trailing_newline}'

    after_obj = parse_json_object_no_duplicates(after_raw_text, context='seeded_trading_config')

    added_keys = set(after_obj.keys()) - set(before_obj.keys())
    removed_keys = set(before_obj.keys()) - set(after_obj.keys())
    if added_keys != {STRATEGY_GOVERNANCE_KEY} or removed_keys:
        raise RuntimeError('seeded_trading_config_key_diff_invalid')

    if [k for k in after_obj.keys() if k != STRATEGY_GOVERNANCE_KEY] != list(before_obj.keys()):
        raise RuntimeError('seeded_trading_config_key_order_changed')

    for key, before_value in before_obj.items():
        if not strict_json_equal(after_obj[key], before_value):
            raise RuntimeError(f'seeded_trading_config_other_field_mutated:{key}')

    if not strict_json_equal(after_obj[STRATEGY_GOVERNANCE_KEY], validated):
        raise RuntimeError('seeded_trading_config_block_mismatch')

    return before_obj, after_obj, after_raw_text


def write_private_file(path: Path, text: str, *, allow_overwrite: bool = False) -> None:
    """Atomically create a private (0600) file; refuses to overwrite unless allow_overwrite=True."""
    path.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_WRONLY | os.O_CREAT | (os.O_TRUNC if allow_overwrite else os.O_EXCL)
    fd = os.open(str(path), flags, 0o600)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, 'w', encoding='utf-8', newline='\n') as handle:
            handle.write(text)
    except Exception:
        try:
            os.close(fd)
        except OSError:
            pass
        raise


def _kv_value_url(key: str) -> str:
    return (
        'https://api.cloudflare.com/client/v4/accounts/'
        + os.environ['CF_ACCOUNT_ID']
        + '/storage/kv/namespaces/'
        + os.environ['CF_KV_NAMESPACE_ID']
        + '/values/'
        + quote(key, safe='')
    )


def kv_get_raw_text(key: str, *, timeout: float = 60.0) -> tuple[int, str]:
    """Read raw UTF-8 KV value bytes directly via Cloudflare KV REST API (no re-serialization)."""
    import httpx

    response = httpx.get(
        _kv_value_url(key),
        headers={'Authorization': 'Bearer ' + os.environ['CF_API_TOKEN']},
        timeout=timeout,
        follow_redirects=False,
    )
    return response.status_code, response.content.decode('utf-8')


def kv_put_raw_text(key: str, raw_text: str, *, timeout: float = 60.0) -> dict[str, Any]:
    """Write exact UTF-8 JSON bytes to Cloudflare KV REST API."""
    import httpx

    response = httpx.put(
        _kv_value_url(key),
        content=raw_text.encode('utf-8'),
        headers={
            'Authorization': 'Bearer ' + os.environ['CF_API_TOKEN'],
            'Content-Type': 'application/json',
        },
        timeout=timeout,
        follow_redirects=False,
    )
    try:
        body = json.loads(response.content)
    except ValueError:
        body = {'raw_error': response.content.decode('utf-8', errors='replace')[:200]}
    return {'http_status': response.status_code, 'body': body}


def fetch_worker_merged_config(
    worker_call: Callable[[str], dict[str, Any]],
    *,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Read live Worker merged config from GET /api/admin/config?fresh=1 with bounded retries."""
    last_status: Any = None
    for attempt in range(1, WORKER_READ_ATTEMPTS + 1):
        reply = worker_call('/api/admin/config?fresh=1')
        status = reply.get('http_status')
        body = reply.get('body')
        if status == 200 and isinstance(body, dict):
            return body
        last_status = status
        if status not in WORKER_RETRY_STATUS or attempt == WORKER_READ_ATTEMPTS:
            raise RuntimeError(f'worker_merged_config_read_failed:http_status={last_status}')
        sleep(WORKER_RETRY_PAUSE_SECONDS[min(attempt - 1, len(WORKER_RETRY_PAUSE_SECONDS) - 1)])
    raise RuntimeError(f'worker_merged_config_read_failed:http_status={last_status}')


def kv_readback_eventually(
    read_raw: Callable[[str], tuple[int, str]],
    key: str,
    expected_obj: dict[str, Any],
    *,
    window: float = KV_READBACK_WINDOW_SECONDS,
    interval: float = KV_READBACK_INTERVAL_SECONDS,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> bool:
    """Poll raw KV until readback parses to strictly equal `expected_obj` (handles ~60s edge cache)."""
    deadline = clock() + window
    while True:
        status, text = read_raw(key)
        if status == 200:
            try:
                parsed = parse_json_object_no_duplicates(text, context='kv_readback')
            except ValueError:
                parsed = None
            if parsed is not None and strict_json_equal(parsed, expected_obj):
                return True
        if clock() >= deadline:
            return False
        sleep(interval)


def seed_live_kv(
    governance_block: dict[str, int],
    *,
    execute: bool,
    out_dir: Path | None = None,
    bounds: OrderedDict[str, tuple[int, int]] | None = None,
    read_raw: Callable[[str], tuple[int, str]] | None = None,
    put_raw: Callable[[str, str], dict[str, Any]] | None = None,
    worker_call: Callable[[str], dict[str, Any]] | None = None,
    readback_window: float = KV_READBACK_WINDOW_SECONDS,
    readback_interval: float = KV_READBACK_INTERVAL_SECONDS,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Execute dry-run or live add-only seed against Cloudflare KV `trading:config`."""
    validated = validate_strategy_governance_block(governance_block, bounds=bounds)

    if read_raw is None or put_raw is None or worker_call is None:
        release_tools = str(REPO / 'tools' / 'release')
        if release_tools not in sys.path:
            sys.path.insert(0, release_tools)
        from runtime_context import kv_available, load_environment, worker

        load_environment()
        if not kv_available():
            raise RuntimeError('kv_unavailable_in_controller_cd_use_manual_release')
        if read_raw is None:
            read_raw = kv_get_raw_text
        if put_raw is None:
            put_raw = kv_put_raw_text
        if worker_call is None:
            worker_call = lambda path: worker(path, timeout=WORKER_READ_TIMEOUT_SECONDS)

    status, before_raw_text = read_raw(TRADING_CONFIG_KV_KEY)
    if status == 404:
        raise RuntimeError('trading_config_missing')
    if status != 200:
        raise RuntimeError(f'kv_read_failed:{TRADING_CONFIG_KV_KEY}:http_status={status}')

    before_obj, after_obj, after_raw_text = build_seeded_trading_config_raw(
        before_raw_text,
        validated,
        bounds=bounds,
    )

    merged_before = fetch_worker_merged_config(worker_call, sleep=sleep)
    if STRATEGY_GOVERNANCE_KEY in merged_before:
        raise RuntimeError('worker_merged_config_unexpectedly_contains_strategy_governance')
    merged_before_sha = canonical_sha256(merged_before)

    raw_before_sha = sha256_bytes(before_raw_text.encode('utf-8'))
    raw_after_sha = sha256_bytes(after_raw_text.encode('utf-8'))

    result: dict[str, Any] = {
        'mode': 'execute' if execute else 'dry_run',
        'cloud_writes': 0,
        'kv_key': TRADING_CONFIG_KV_KEY,
        'added_section': STRATEGY_GOVERNANCE_KEY,
        'strategy_governance': validated,
        'other_keys_count': len(before_obj),
        'other_fields_preserved': True,
        'raw_before_sha256': raw_before_sha,
        'raw_after_sha256': raw_after_sha,
        'merged_before_sha256': merged_before_sha,
        'merged_after_sha256': None,
        'merged_config_unchanged': None,
        'readback_verified': False,
    }

    if out_dir is not None:
        resolved_out = out_dir.resolve()
        before_path = resolved_out / 'trading-config-before.json'
        after_path = resolved_out / 'trading-config-after.json'
        write_private_file(before_path, before_raw_text, allow_overwrite=False)
        write_private_file(after_path, after_raw_text, allow_overwrite=False)
        result['backup_file'] = str(before_path)
        result['candidate_file'] = str(after_path)

    if not execute:
        return result

    # Optimistic concurrency recheck right before writing (KV has no CAS).
    recheck_status, recheck_raw_text = read_raw(TRADING_CONFIG_KV_KEY)
    if recheck_status != 200 or recheck_raw_text != before_raw_text:
        raise RuntimeError(f'production_config_changed_before_write:{TRADING_CONFIG_KV_KEY}')

    put_reply = put_raw(TRADING_CONFIG_KV_KEY, after_raw_text)
    put_body = put_reply.get('body')
    if put_reply.get('http_status') != 200 or not (isinstance(put_body, dict) and put_body.get('success') is True):
        raise RuntimeError(f'kv_write_failed:{TRADING_CONFIG_KV_KEY}')

    result['cloud_writes'] = 1

    if not kv_readback_eventually(
        read_raw,
        TRADING_CONFIG_KV_KEY,
        after_obj,
        window=readback_window,
        interval=readback_interval,
        clock=clock,
        sleep=sleep,
    ):
        raise RuntimeError(f'kv_readback_failed:{TRADING_CONFIG_KV_KEY}')
    result['readback_verified'] = True

    merged_after = fetch_worker_merged_config(worker_call, sleep=sleep)
    if STRATEGY_GOVERNANCE_KEY in merged_after:
        raise RuntimeError('merged_config_leaked_strategy_governance_after_seed')
    merged_after_sha = canonical_sha256(merged_after)
    if merged_after_sha != merged_before_sha or not strict_json_equal(merged_after, merged_before):
        raise RuntimeError('merged_config_changed_after_seed')

    result['merged_after_sha256'] = merged_after_sha
    result['merged_config_unchanged'] = True
    return result


def seed_offline_file(
    input_file: Path,
    output_file: Path | None,
    governance_block: dict[str, int],
    *,
    execute: bool,
    bounds: OrderedDict[str, tuple[int, int]] | None = None,
) -> dict[str, Any]:
    """Execute dry-run or file-output add-only seed against a local raw `trading:config` JSON file."""
    validated = validate_strategy_governance_block(governance_block, bounds=bounds)
    before_raw_text = input_file.read_text(encoding='utf-8')
    before_obj, _, after_raw_text = build_seeded_trading_config_raw(
        before_raw_text,
        validated,
        bounds=bounds,
    )

    result: dict[str, Any] = {
        'mode': 'execute' if execute else 'dry_run',
        'source': 'offline_file',
        'cloud_writes': 0,
        'file_writes': 0,
        'kv_key': TRADING_CONFIG_KV_KEY,
        'added_section': STRATEGY_GOVERNANCE_KEY,
        'strategy_governance': validated,
        'other_keys_count': len(before_obj),
        'other_fields_preserved': True,
        'raw_before_sha256': sha256_bytes(before_raw_text.encode('utf-8')),
        'raw_after_sha256': sha256_bytes(after_raw_text.encode('utf-8')),
        'input_file': str(input_file.resolve()),
        'output_file': str(output_file.resolve()) if output_file is not None else None,
    }

    if not execute:
        return result

    if output_file is None:
        raise ValueError('offline_execute_requires_output_file')
    if output_file.resolve() == input_file.resolve():
        raise ValueError('offline_output_file_cannot_equal_input_file')
    if output_file.exists():
        raise FileExistsError(f'output_file_already_exists:{output_file}')

    write_private_file(output_file, after_raw_text, allow_overwrite=False)
    result['file_writes'] = 1
    return result


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            'Add-only seed CLI for trading:config.strategyGovernance (board#551). '
            'Defaults to dry-run; pass --execute only after Wei go.'
        ),
    )
    for field_name, flag in FIELD_CLI_FLAGS:
        parser.add_argument(
            flag,
            dest=field_name,
            required=True,
            type=str,
            help=f'Required integer for strategyGovernance.{field_name} (no default).',
        )
    parser.add_argument(
        '--execute',
        action='store_true',
        default=False,
        help='Actually write KV (or --output-file in offline mode). Default is dry-run (0 writes).',
    )
    parser.add_argument(
        '--out-dir',
        type=Path,
        default=None,
        help='Optional private directory (live mode) to write 0600 trading-config-before.json and trading-config-after.json.',
    )
    parser.add_argument(
        '--input-file',
        type=Path,
        default=None,
        help='Optional offline mode: read raw trading:config JSON from local file instead of live KV.',
    )
    parser.add_argument(
        '--output-file',
        type=Path,
        default=None,
        help='Offline mode destination file (required with --input-file --execute; never overwritten if exists).',
    )
    return parser


def parse_cli_governance_block(
    args: argparse.Namespace,
    *,
    bounds: OrderedDict[str, tuple[int, int]] | None = None,
) -> dict[str, int]:
    raw_block: dict[str, int] = {}
    for field_name, _ in FIELD_CLI_FLAGS:
        raw_block[field_name] = parse_strict_int(getattr(args, field_name), field_name)
    return validate_strategy_governance_block(raw_block, bounds=bounds)


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    if args.input_file is None and args.output_file is not None:
        parser.error('--output-file requires --input-file')
    if args.input_file is not None and args.out_dir is not None:
        parser.error('--out-dir cannot be combined with --input-file (use --output-file)')

    bounds = load_field_bounds()
    block = parse_cli_governance_block(args, bounds=bounds)

    if args.input_file is not None:
        report = seed_offline_file(
            args.input_file,
            args.output_file,
            block,
            execute=args.execute,
            bounds=bounds,
        )
    else:
        report = seed_live_kv(
            block,
            execute=args.execute,
            out_dir=args.out_dir,
            bounds=bounds,
        )

    # Print metadata & checksums only — NEVER raw trading:config contents.
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
