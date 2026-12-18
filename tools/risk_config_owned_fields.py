"""board#736: KV-owned trading:risk_config fields have no program default, so a full value written to KV
without one of them stops new buys. Every code writer refuses such a value; this is the Python side.

The field list has one source, worker/src/lib/riskConfig.ts (KV_OWNED_POSITION_FIELDS,
KV_OWNED_PORTFOLIO_FIELDS); it is parsed from there, never copied (contract:
ml-controller/tests/test_risk_config_owned_fields.py compares it with the TypeScript values).

  python3 tools/risk_config_owned_fields.py check <value-file>   # before a manual write (config/kv/README.md)
"""
from __future__ import annotations

import json
from pathlib import Path
import re
import sys

SOURCE = Path(__file__).resolve().parents[1] / 'worker' / 'src' / 'lib' / 'riskConfig.ts'
LISTS = (('position', 'KV_OWNED_POSITION_FIELDS'), ('portfolio', 'KV_OWNED_PORTFOLIO_FIELDS'))


def kv_owned_fields(source: Path = SOURCE) -> tuple[str, ...]:
    """'section.field' paths, in source order. Unreadable source or an empty list fails closed."""
    text = source.read_text(encoding='utf-8')
    paths = []
    for section, name in LISTS:
        match = re.search(r'export const ' + name + r' = \[(.*?)\] as const', text, re.S)
        items = re.findall(r"'([A-Za-z0-9_]+)'", match.group(1)) if match else []
        if not items:
            raise RuntimeError('kv_owned_fields_unreadable:' + name)
        paths += [section + '.' + item for item in items]
    return tuple(paths)


def missing_kv_owned_fields(config) -> list[str]:
    """KV-owned paths the value lacks (section not an object, field absent or null)."""
    missing = []
    for path in kv_owned_fields():
        section, key = path.split('.')
        block = config.get(section) if isinstance(config, dict) else None
        if not isinstance(block, dict) or block.get(key) is None:
            missing.append(path)
    return missing


def require_complete_risk_config(config, context: str) -> None:
    missing = missing_kv_owned_fields(config)
    if missing:
        raise RuntimeError('risk_config_write_refused_missing_kv_owned:' + context + ':' + json.dumps(missing))


if __name__ == '__main__':
    if len(sys.argv) != 3 or sys.argv[1] != 'check':
        raise SystemExit('usage: risk_config_owned_fields.py check <value-file>')
    value = json.loads(Path(sys.argv[2]).read_text(encoding='utf-8'))
    missing = missing_kv_owned_fields(value)
    # Field names only, never a value.
    print(json.dumps({'complete': not missing, 'missing_kv_owned_fields': missing}))
    sys.exit(1 if missing else 0)
