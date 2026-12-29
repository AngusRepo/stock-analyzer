#!/usr/bin/env python3
"""Runtime proof tool for `ml-controller/services/allocator_source_equivalence.json` (board#1038).

Proves empirically — never by static code inspection alone — that two git revisions
of the 45-file allocator source set produce bit-for-bit identical full portfolio
plans and output rows across fixed frozen historical dates and all OPB v3 arms.

Usage (during release train assembly; read-only on prod, zero network):
  python3 tools/prove_allocator_source_equivalence.py \
      --old-ref <live-commit-sha> \
      --new-ref <candidate-commit-sha> \
      --snapshots-dir <fixed-frozen-snapshots-dir> \
      --snapshot-manifest <tracked-snapshot-manifest.json> \
      --policy <live-opb-v3-policy.json> \
      --tabpack-dir <local-tabpack-dir> \
      --min-dates 5 \
      --out-report ml-controller/services/allocator_source_equivalence_proof.json \
      --write-cert ml-controller/services/allocator_source_equivalence.json

Safety invariants (all fail-closed):
- Immediately removes any pre-existing `--write-cert` / `--out-report` targets
  before execution begins; final files are written via sibling temp file + atomic
  `os.replace` ONLY after every gate passes.
- Runs `old` and `new` sequentially in separate isolated Python subprocesses
  (`nice +19`, single-thread BLAS, zero network — TabPack never calls GCS).
- Compares ENTIRE `plan` and `output_rows` bit-for-bit (IEEE-754 double bit
  equality, `int != bool`, NaN/Inf fail-closed), excluding ONLY explicitly named
  pre-certificate source-hash metadata fields.
- Executed-line coverage gate: every changed executable statement in every
  modified allocator file MUST execute at runtime (`new` for added/replaced lines,
  `old` for deleted/replaced lines). Comment/docstring-only edits pass via AST
  equivalence. Uncovered executable edits fail closed (`CANNOT_PROVE`, no cert).
- Mandatory scenario checklist gate: requires holdings with reduction, locked
  holding, forbidden-buy holding, halted day, >= `HARD_MIN_DATES` non-halted days
  with positive exposure, correlation exclusion (`excluded_pairs_v2`), empty book,
  and R33 model coverage, plus per-arm non-halted solve floor and counterfactual
  replay on halted days when enabled.
- Environment & provenance gate: refuses if `requirements.txt`, `constraints.txt`,
  or `Dockerfile` changed between revisions; requires OPB v3 `--policy`; requires
  git commits (never dirty dirs) and tracked `--snapshot-manifest` to emit a cert;
  rejects `signal_date != runtime.signal_date` and duplicate dateless snapshots.
- Privacy contract: `EQUIVALENT` proof reports committed to git contain ZERO stock
  symbols, holdings, weights, or performance numbers.
"""
from __future__ import annotations

import argparse
import ast
from copy import deepcopy
from datetime import datetime, timezone
import difflib
from functools import lru_cache
import gc
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import struct
import subprocess
import sys
import tempfile
from typing import Any
import warnings

SCHEMA_VERSION = 'allocator-source-equivalence-v1'
SCOPE = 'frozen_allocation_economics_unchanged'
PROOF_SCHEMA_VERSION = 'allocator-source-equivalence-proof-v1'
SNAPSHOT_MANIFEST_SCHEMA = 'allocator-equiv-snapshot-manifest-v1'

HARD_MIN_DATES = 5
MIN_OK_NON_HALTED_PER_ARM = 3
WEIGHT_SUPPORT = 1e-7
MAX_REPORTED_DIFFS = 50

ALLOCATOR_MODULE_REL = 'ml-controller/services/paired_nav_collection.py'
SERVICES_PREFIX = 'ml-controller/services/'
EQUIV_CERT_REL = 'ml-controller/services/allocator_source_equivalence.json'
EQUIV_PROOF_REL = 'ml-controller/services/allocator_source_equivalence_proof.json'
ENV_LOCK_FILES = (
    'ml-controller/requirements.txt',
    'ml-controller/constraints.txt',
    'Dockerfile',
)

REQUIRED_SCENARIOS = (
    'has_holdings_with_reduction',
    'has_locked_holding',
    'has_forbidden_buy_holding',
    'has_halted_day',
    'has_non_halted_day',
    'has_correlation_exclusion',
    'has_empty_book',
    'has_r33_model',
)

# ONLY pre-certificate source-hash metadata may be excluded from full plan/row comparison.
# Any new field added to plan or output_rows is compared bit-for-bit by default.
EXCLUDED_PLAN_TOP_KEYS = frozenset({'policy_identity', 'plan_id'})
EXCLUDED_PLAN_OPB_KEYS = frozenset({'context_identity', 'approved_policy_identity'})
EXCLUDED_ROW_ALPHA_KEYS = frozenset({'plan_id', 'policy_identity'})
EXCLUDED_ROW_OPB_KEYS = frozenset({'context_identity', 'approved_policy_identity'})

_HEX64_RE = re.compile(r'^[0-9a-f]{64}$')
_DATE_STRIP_KEYS = frozenset({'signal_date', 'frozen_at', 'as_of', 'business_date', 'captured_at'})

REPO_ROOT = Path(__file__).resolve().parents[1]


class EquivalenceProofError(RuntimeError):
    """Fail-closed error during equivalence proof."""


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _canonical_json_bytes(obj: Any) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('utf-8')


def _canonical_digest(obj: Any) -> str:
    return _sha256_bytes(_canonical_json_bytes(obj))


def _atomic_write_text(target: Path, text: str) -> None:
    """Write via sibling temp file + fsync + atomic os.replace."""
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f'.{target.name}.', suffix='.tmp', dir=str(target.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, target)
    except Exception:
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def _git(repo: Path, *args: str) -> str:
    res = subprocess.run(
        ['git', '-C', str(repo), *args],
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        raise EquivalenceProofError(f'git_failed:{" ".join(args[:3])}:{res.stderr.strip()[:240]}')
    return res.stdout.strip()


def _read_optional_file_at_ref(repo: Path, info: dict[str, Any], rel_path: str) -> bytes | None:
    if info['kind'] == 'dir':
        p = Path(info['path']) / rel_path
        return p.read_bytes() if p.is_file() else None
    res = subprocess.run(
        ['git', '-C', str(repo), 'show', f"{info['commit_sha']}:{rel_path}"],
        capture_output=True,
        check=False,
    )
    if res.returncode != 0:
        return None
    return res.stdout


def _extract_allocator_file_names(repo_or_dir: Path, rev: str | None) -> tuple[str, ...]:
    """Read the exact tuple of hashed filenames from `allocator_runtime_source_identity`."""
    sys.path.insert(0, str(REPO_ROOT / 'ci'))
    from repin_static import _extract_single_string_tuple_from_function, read_regular_git_blob

    if rev is None:
        src = (repo_or_dir / ALLOCATOR_MODULE_REL).read_bytes()
    else:
        src = read_regular_git_blob(repo_or_dir, rev, ALLOCATOR_MODULE_REL)
    return _extract_single_string_tuple_from_function(src, 'allocator_runtime_source_identity')


def compute_source_identities(repo: Path, ref: str) -> dict[str, Any]:
    """Compute runtime & effective policy source identities for a git rev or directory."""
    sys.path.insert(0, str(REPO_ROOT / 'ci'))
    from repin_static import _apply_allocator_equivalence, read_regular_git_blob

    candidate_dir = Path(ref)
    if candidate_dir.is_dir() and (candidate_dir / ALLOCATOR_MODULE_REL).is_file():
        resolved_dir = candidate_dir.resolve()
        names = _extract_allocator_file_names(resolved_dir, None)
        runtime_id = {
            name: _sha256_bytes((resolved_dir / SERVICES_PREFIX / name).read_bytes())
            for name in names
        }
        cert_bytes = (resolved_dir / EQUIV_CERT_REL).read_bytes()
        proof_path = resolved_dir / EQUIV_PROOF_REL
        proof_bytes = proof_path.read_bytes() if proof_path.is_file() else None
        effective_id = _apply_allocator_equivalence(runtime_id, cert_bytes, proof_bytes=proof_bytes)
        return {
            'ref': ref,
            'kind': 'dir',
            'path': str(resolved_dir),
            'commit_sha': None,  # Never claim a git commit SHA for a mutable directory
            'runtime_source_identity': runtime_id,
            'effective_policy_source_identity': effective_id,
        }

    commit_sha = _git(repo, 'rev-parse', '--verify', f'{ref}^{{commit}}')
    names = _extract_allocator_file_names(repo, commit_sha)
    runtime_id = {
        name: _sha256_bytes(read_regular_git_blob(repo, commit_sha, SERVICES_PREFIX + name))
        for name in names
    }
    cert_bytes = read_regular_git_blob(repo, commit_sha, EQUIV_CERT_REL)
    proof_res = subprocess.run(
        ['git', '-C', str(repo), 'show', f'{commit_sha}:{EQUIV_PROOF_REL}'],
        capture_output=True,
        check=False,
    )
    proof_bytes = proof_res.stdout if proof_res.returncode == 0 else None
    effective_id = _apply_allocator_equivalence(
        runtime_id, cert_bytes, proof_bytes=proof_bytes, repo=repo, rev=commit_sha
    )
    return {
        'ref': ref,
        'kind': 'git_rev',
        'path': None,
        'commit_sha': commit_sha,
        'runtime_source_identity': runtime_id,
        'effective_policy_source_identity': effective_id,
    }


def verify_dependency_files_unchanged(
    repo: Path,
    old_info: dict[str, Any],
    new_info: dict[str, Any],
) -> dict[str, str | None]:
    """Fail closed if requirements.txt, constraints.txt, or Dockerfile differ between old & new."""
    digests: dict[str, str | None] = {}
    for rel in ENV_LOCK_FILES:
        old_b = _read_optional_file_at_ref(repo, old_info, rel)
        new_b = _read_optional_file_at_ref(repo, new_info, rel)
        if old_b != new_b:
            raise EquivalenceProofError(f'runtime_environment_changed:{rel}')
        digests[rel] = _sha256_bytes(new_b) if new_b is not None else None
    return digests


# ---------------------------------------------------------------------------
# AST & Executed-Line Coverage Gate (CR Mandatory #1b)
# ---------------------------------------------------------------------------

def _strip_docstrings(tree: ast.AST) -> ast.AST:
    """Return a deep copy of AST with module/class/function docstrings removed."""
    copied = deepcopy(tree)
    for node in ast.walk(copied):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            body = getattr(node, 'body', None)
            if (
                body
                and isinstance(body[0], ast.Expr)
                and isinstance(body[0].value, ast.Constant)
                and isinstance(body[0].value.value, str)
            ):
                node.body = body[1:]
    return copied


def _is_comment_or_docstring_only_py(old_src: str, new_src: str) -> bool:
    try:
        old_tree = ast.parse(old_src)
        new_tree = ast.parse(new_src)
    except SyntaxError:
        return False
    return ast.dump(_strip_docstrings(old_tree), include_attributes=False) == ast.dump(
        _strip_docstrings(new_tree), include_attributes=False
    )


def _collect_docstring_expr_ids(tree: ast.AST) -> set[int]:
    ids: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            body = getattr(node, 'body', None)
            if (
                body
                and isinstance(body[0], ast.Expr)
                and isinstance(body[0].value, ast.Constant)
                and isinstance(body[0].value.value, str)
            ):
                ids.add(id(body[0]))
    return ids


_COMPOUND_STMTS = (
    ast.FunctionDef,
    ast.AsyncFunctionDef,
    ast.ClassDef,
    ast.If,
    ast.For,
    ast.AsyncFor,
    ast.While,
    ast.With,
    ast.AsyncWith,
    ast.Try,
    ast.Match if hasattr(ast, 'Match') else ast.Try,
)


_UNPROVABLE_EXPR_NODES = (
    ast.IfExp,
    ast.BoolOp,
    ast.Lambda,
    ast.ListComp,
    ast.SetComp,
    ast.DictComp,
    ast.GeneratorExp,
)
_MATCH_NODE = getattr(ast, 'Match', None)


def _node_contains_unprovable_expr(node: ast.AST | None) -> str | None:
    if node is None:
        return None
    for sub in ast.walk(node):
        if _MATCH_NODE is not None and isinstance(sub, _MATCH_NODE):
            return 'match_statement'
        if isinstance(sub, _UNPROVABLE_EXPR_NODES):
            return f'conditional_or_shortcircuit_expr:{type(sub).__name__}'
    return None


def _analyze_python_source_lines(src: str) -> tuple[dict[int, set[int]], dict[int, str]]:
    """Conservatively classify executable lines in a Python module (board#1038 SA rule).

    Returns `(line_to_required_set, unprovable_lines)`:
    - Module top-level non-def statements (constants, imports, assignments, lambdas, etc.)
      and ALL class-level constructs (headers, bases, decorators, attributes) -> `unprovable_lines`.
    - Function decorators -> `unprovable_lines`.
    - Any statement (or compound header) containing `IfExp`, `BoolOp` (`and`/`or`),
      `Lambda`, comprehensions, or `match`/`case` -> `unprovable_lines`.
    - Remaining simple/header statements inside function bodies -> `line_to_required_set`
      requiring call-time runtime execution (`sys.settrace` disabled during imports).
    - Docstrings and pure comment/blank lines are excluded from both maps.
    """
    try:
        tree = ast.parse(src)
    except SyntaxError as exc:
        raise EquivalenceProofError(f'allocator_source_syntax_error:{exc.msg}') from None
    doc_ids = _collect_docstring_expr_ids(tree)
    line_to_required_set: dict[int, set[int]] = {}
    unprovable_lines: dict[int, str] = {}

    def _mark_unprovable(start: int, end: int | None, reason: str) -> None:
        for ln in range(start, max(start, end or start) + 1):
            unprovable_lines[ln] = reason

    def _first_exec_lines_in_body(body: list[ast.stmt]) -> set[int]:
        for stmt in body:
            if id(stmt) in doc_ids:
                continue
            start = getattr(stmt, 'lineno', None)
            end = getattr(stmt, 'end_lineno', start)
            if start is not None:
                return set(range(start, (end or start) + 1))
        return set()

    def _walk_func_stmt(stmt: ast.stmt) -> None:
        if id(stmt) in doc_ids:
            return
        start = getattr(stmt, 'lineno', None)
        end = getattr(stmt, 'end_lineno', start)
        if start is None:
            return

        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for dec in stmt.decorator_list:
                _mark_unprovable(dec.lineno, getattr(dec, 'end_lineno', dec.lineno), 'decorator_change')
            body_first = _first_exec_lines_in_body(stmt.body)
            body_start = min((getattr(s, 'lineno', start) for s in stmt.body), default=start)
            if body_first:
                for ln in range(start, body_start):
                    line_to_required_set[ln] = body_first
            else:
                _mark_unprovable(start, end, 'empty_function_body')
            for child in stmt.body:
                _walk_func_stmt(child)
            return

        if isinstance(stmt, ast.ClassDef):
            _mark_unprovable(start, end, 'class_level_change')
            return

        if _MATCH_NODE is not None and isinstance(stmt, _MATCH_NODE):
            _mark_unprovable(start, end, 'match_statement')
            return

        if isinstance(stmt, _COMPOUND_STMTS):
            test_node = getattr(stmt, 'test', None) or getattr(stmt, 'iter', None)
            hdr_end = getattr(test_node, 'end_lineno', start) if test_node is not None else start
            hdr_unprov = _node_contains_unprovable_expr(test_node)
            if hdr_unprov is not None:
                _mark_unprovable(start, hdr_end, hdr_unprov)
            else:
                hdr_set = set(range(start, max(start, hdr_end) + 1))
                for ln in hdr_set:
                    line_to_required_set[ln] = hdr_set
            for attr in ('body', 'orelse', 'finalbody'):
                for child in getattr(stmt, attr, []) or []:
                    _walk_func_stmt(child)
            for handler in getattr(stmt, 'handlers', []) or []:
                h_start = getattr(handler, 'lineno', None)
                if h_start is not None:
                    line_to_required_set[h_start] = {h_start}
                for child in handler.body:
                    _walk_func_stmt(child)
            return

        # Simple statement inside a function body
        unprov = _node_contains_unprovable_expr(stmt)
        if unprov is not None:
            _mark_unprovable(start, end, unprov)
            return
        stmt_lines = set(range(start, (end or start) + 1))
        for ln in stmt_lines:
            line_to_required_set[ln] = stmt_lines

    for top_stmt in tree.body:
        if id(top_stmt) in doc_ids:
            continue
        start = getattr(top_stmt, 'lineno', None)
        end = getattr(top_stmt, 'end_lineno', start)
        if start is None:
            continue
        if isinstance(top_stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
            _walk_func_stmt(top_stmt)
        elif isinstance(top_stmt, ast.ClassDef):
            # Entire class definition (bases, decorators, attributes, methods) conservatively unprovable
            # if class header/attributes change; method bodies still checked if only method body changes.
            for dec in top_stmt.decorator_list:
                _mark_unprovable(dec.lineno, getattr(dec, 'end_lineno', dec.lineno), 'class_level_change')
            body_start = min((getattr(s, 'lineno', start) for s in top_stmt.body), default=start)
            _mark_unprovable(start, max(start, body_start - 1), 'class_level_change')
            for member in top_stmt.body:
                if id(member) in doc_ids:
                    continue
                if isinstance(member, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    _walk_func_stmt(member)
                else:
                    m_start = getattr(member, 'lineno', start)
                    m_end = getattr(member, 'end_lineno', m_start)
                    _mark_unprovable(m_start, m_end, 'class_level_change')
        else:
            # Module-level constant / assignment / import / lambda / expression -> unprovable
            _mark_unprovable(start, end, 'module_level_change')

    return line_to_required_set, unprovable_lines


def _changed_line_numbers(old_src: str, new_src: str) -> tuple[set[int], set[int]]:
    """Return (changed_old_1based_lines, changed_new_1based_lines)."""
    old_lines = old_src.splitlines()
    new_lines = new_src.splitlines()
    sm = difflib.SequenceMatcher(None, old_lines, new_lines)
    old_changed: set[int] = set()
    new_changed: set[int] = set()
    for tag, i1, i2, j1, j2 in sm.get_opcodes():
        if tag == 'equal':
            continue
        if tag in ('delete', 'replace'):
            old_changed.update(range(i1 + 1, i2 + 1))
        if tag in ('insert', 'replace'):
            new_changed.update(range(j1 + 1, j2 + 1))
    return old_changed, new_changed


def analyze_changed_files_for_coverage(
    old_dir: Path,
    new_dir: Path,
    changed_files: list[str],
) -> dict[str, dict[str, Any]]:
    """Classify each changed allocator file and compute required executable lines."""
    analysis: dict[str, dict[str, Any]] = {}
    for name in sorted(changed_files):
        old_bytes = (old_dir / SERVICES_PREFIX / name).read_bytes()
        new_bytes = (new_dir / SERVICES_PREFIX / name).read_bytes()
        if not name.endswith('.py'):
            try:
                if json.loads(old_bytes.decode('utf-8')) == json.loads(new_bytes.decode('utf-8')):
                    analysis[name] = {
                        'classification': 'whitespace_only_json',
                        'needs_trace': False,
                        'old_required': {},
                        'new_required': {},
                        'unprovable_old': {},
                        'unprovable_new': {},
                    }
                    continue
            except (UnicodeDecodeError, json.JSONDecodeError):
                pass
            analysis[name] = {
                'classification': 'unprovable_non_python_change',
                'needs_trace': False,
                'old_required': {},
                'new_required': {},
                'unprovable_old': {},
                'unprovable_new': {},
            }
            continue

        old_src = old_bytes.decode('utf-8')
        new_src = new_bytes.decode('utf-8')
        if _is_comment_or_docstring_only_py(old_src, new_src):
            analysis[name] = {
                'classification': 'comment_or_docstring_only',
                'needs_trace': False,
                'old_required': {},
                'new_required': {},
                'unprovable_old': {},
                'unprovable_new': {},
            }
            continue

        old_changed, new_changed = _changed_line_numbers(old_src, new_src)
        old_map, old_unprov_map = _analyze_python_source_lines(old_src)
        new_map, new_unprov_map = _analyze_python_source_lines(new_src)
        unprov_old = {ln: old_unprov_map[ln] for ln in sorted(old_changed) if ln in old_unprov_map}
        unprov_new = {ln: new_unprov_map[ln] for ln in sorted(new_changed) if ln in new_unprov_map}
        old_req = {ln: old_map[ln] for ln in sorted(old_changed) if ln in old_map and ln not in unprov_old}
        new_req = {ln: new_map[ln] for ln in sorted(new_changed) if ln in new_map and ln not in unprov_new}
        if unprov_old or unprov_new:
            analysis[name] = {
                'classification': 'unprovable_conservative_ast_change',
                'needs_trace': False,
                'old_required': old_req,
                'new_required': new_req,
                'unprovable_old': unprov_old,
                'unprovable_new': unprov_new,
            }
        else:
            analysis[name] = {
                'classification': 'executable_code_changed',
                'needs_trace': True,
                'old_required': old_req,
                'new_required': new_req,
                'unprovable_old': {},
                'unprovable_new': {},
            }
    return analysis


def evaluate_coverage_gate(
    file_analysis: dict[str, dict[str, Any]],
    old_executed: dict[str, list[int]],
    new_executed: dict[str, list[int]],
) -> tuple[bool, dict[str, Any]]:
    """Verify every changed executable statement actually executed in old/new workers."""
    all_covered = True
    summary: dict[str, Any] = {}
    for name, info in sorted(file_analysis.items()):
        cls = info['classification']
        if cls in ('comment_or_docstring_only', 'whitespace_only_json'):
            summary[name] = {
                'classification': cls,
                'passed': True,
                'uncovered_old_lines': [],
                'uncovered_new_lines': [],
            }
            continue
        if cls in ('unprovable_non_python_change', 'unprovable_conservative_ast_change'):
            all_covered = False
            summary[name] = {
                'classification': cls,
                'passed': False,
                'unprovable_old': {str(k): v for k, v in sorted((info.get('unprovable_old') or {}).items())[:30]},
                'unprovable_new': {str(k): v for k, v in sorted((info.get('unprovable_new') or {}).items())[:30]},
                'uncovered_old_lines': [],
                'uncovered_new_lines': [],
            }
            continue

        old_hits = set(old_executed.get(name) or [])
        new_hits = set(new_executed.get(name) or [])
        uncovered_old = [
            ln for ln, req_set in sorted(info['old_required'].items()) if not (old_hits & req_set)
        ]
        uncovered_new = [
            ln for ln, req_set in sorted(info['new_required'].items()) if not (new_hits & req_set)
        ]
        # Fail-closed guard: if AST differed yet both required sets are empty, refuse to prove.
        if not info['old_required'] and not info['new_required']:
            passed = False
        else:
            passed = not uncovered_old and not uncovered_new
        if not passed:
            all_covered = False
        summary[name] = {
            'classification': cls,
            'passed': passed,
            'changed_old_exec_lines': len(info['old_required']),
            'changed_new_exec_lines': len(info['new_required']),
            'uncovered_old_lines': uncovered_old[:30],
            'uncovered_new_lines': uncovered_new[:30],
        }
    return all_covered, summary


# ---------------------------------------------------------------------------
# Snapshot Loading, Validation & Dateless Content Deduplication (CR #6)
# ---------------------------------------------------------------------------

def _strip_dates_recursive(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {
            k: _strip_dates_recursive(v)
            for k, v in obj.items()
            if k not in _DATE_STRIP_KEYS
        }
    if isinstance(obj, list):
        return [_strip_dates_recursive(v) for v in obj]
    return obj


def load_snapshot_file(path: Path) -> tuple[str, dict[str, Any], str, str]:
    """Load cached offline snapshot or raw paired_nav_journal snapshot.

    Returns (signal_date, normalized_inputs_dict, raw_file_sha256, dateless_content_sha256).
    Enforces `signal_date == runtime.signal_date` when both are present.
    """
    raw = path.read_bytes()
    file_sha = _sha256_bytes(raw)
    payload_bytes = gzip.decompress(raw) if path.name.endswith('.gz') else raw
    doc = json.loads(payload_bytes.decode('utf-8'))
    if not isinstance(doc, dict):
        raise EquivalenceProofError(f'snapshot_not_object:{path.name}')

    inputs: dict[str, Any]
    frozen_pol: dict[str, Any]
    top_date: str | None = None

    # Shape 1: opb_v3_offline_replay cache format
    if 'inputs' in doc and isinstance(doc['inputs'], dict) and 'l4Distribution' in doc['inputs']:
        raw_inputs = doc['inputs']
        frozen_pol = raw_inputs['l4Distribution']
        top_date = str(doc['signal_date']) if doc.get('signal_date') else None
        inputs = {
            'recommendations': raw_inputs['recommendations'],
            'return_history': raw_inputs['return_history'],
            'l4Distribution': frozen_pol,
            'opb_reward_ledger': raw_inputs.get('opb_reward_ledger') or [],
        }
    else:
        # Shape 2: paired_nav_journal read_snapshot() format
        content = (doc.get('payload') or {}).get('content') if isinstance(doc.get('payload'), dict) else None
        if not (isinstance(content, dict) and isinstance(content.get('inputs'), dict)):
            raise EquivalenceProofError(f'snapshot_unrecognized_shape:{path.name}')
        raw_inputs = content['inputs']
        alpha_policy = raw_inputs.get('alpha_policy') or {}
        frozen_pol = alpha_policy.get('l4Distribution')
        if not isinstance(frozen_pol, dict):
            raise EquivalenceProofError(f'snapshot_missing_l4Distribution:{path.name}')
        manifest = doc.get('manifest') if isinstance(doc.get('manifest'), dict) else {}
        top_date = str(manifest['signal_date']) if manifest.get('signal_date') else None
        inputs = {
            'recommendations': raw_inputs['recommendations'],
            'return_history': raw_inputs['return_history'],
            'l4Distribution': frozen_pol,
            'opb_reward_ledger': raw_inputs.get('opb_reward_ledger') or [],
        }

    runtime = frozen_pol.get('runtime') if isinstance(frozen_pol.get('runtime'), dict) else {}
    runtime_date = str(runtime.get('signal_date') or '')
    if not runtime_date:
        raise EquivalenceProofError(f'snapshot_missing_runtime_signal_date:{path.name}')
    if top_date is not None and top_date != runtime_date:
        raise EquivalenceProofError(
            f'snapshot_signal_date_mismatch:{path.name}:top={top_date}:runtime={runtime_date}'
        )
    account = runtime.get('account') if isinstance(runtime.get('account'), dict) else {}
    acct_date = account.get('signal_date')
    if acct_date is not None and str(acct_date) != runtime_date:
        raise EquivalenceProofError(
            f'snapshot_account_signal_date_mismatch:{path.name}:account={acct_date}:runtime={runtime_date}'
        )

    dateless_payload = {
        'recommendations': _strip_dates_recursive(inputs['recommendations']),
        'return_history': _strip_dates_recursive(inputs['return_history']),
        'holdings': _strip_dates_recursive(account.get('holdings') or []),
        'risk_limits': _strip_dates_recursive(account.get('risk_limits') or {}),
    }
    dateless_sha = _canonical_digest(dateless_payload)
    return runtime_date, inputs, file_sha, dateless_sha


def discover_snapshots(snapshots_dir: Path | None, explicit_files: list[Path]) -> list[Path]:
    paths: list[Path] = []
    if snapshots_dir is not None:
        if not snapshots_dir.is_dir():
            raise EquivalenceProofError(f'snapshots_dir_missing:{snapshots_dir}')
        for p in sorted(snapshots_dir.iterdir()):
            if not p.is_file():
                continue
            name = p.name
            if not (name.endswith('.json') or name.endswith('.json.gz')):
                continue
            if name.startswith('prices.'):
                continue
            paths.append(p.resolve())
    for p in explicit_files:
        if not p.is_file():
            raise EquivalenceProofError(f'snapshot_file_missing:{p}')
        paths.append(p.resolve())
    seen: set[Path] = set()
    unique: list[Path] = []
    for p in paths:
        if p not in seen:
            seen.add(p)
            unique.append(p)
    return unique


def validate_snapshot_manifest(
    manifest_path: Path,
    file_digests: dict[str, str],
    *,
    repo: Path | None = None,
    require_tracked_at_commit: str | None = None,
) -> str:
    """Verify every loaded snapshot's SHA256 against a snapshot manifest JSON."""
    if not manifest_path.is_file():
        raise EquivalenceProofError(f'snapshot_manifest_missing:{manifest_path}')
    raw = manifest_path.read_bytes()
    manifest_sha = _sha256_bytes(raw)
    if require_tracked_at_commit is not None and repo is not None:
        try:
            rel = manifest_path.resolve().relative_to(repo.resolve()).as_posix()
        except ValueError:
            raise EquivalenceProofError('snapshot_manifest_outside_repo') from None
        res = subprocess.run(
            ['git', '-C', str(repo), 'show', f'{require_tracked_at_commit}:{rel}'],
            capture_output=True,
            check=False,
        )
        if res.returncode != 0 or res.stdout != raw:
            raise EquivalenceProofError(f'snapshot_manifest_not_tracked_at_commit:{rel}')

    doc = json.loads(raw.decode('utf-8'))
    if not isinstance(doc, dict) or doc.get('schema_version') != SNAPSHOT_MANIFEST_SCHEMA:
        raise EquivalenceProofError('snapshot_manifest_schema_invalid')
    entries = doc.get('snapshots')
    if not isinstance(entries, dict) or not entries:
        raise EquivalenceProofError('snapshot_manifest_entries_missing')
    for dt, actual_sha in sorted(file_digests.items()):
        expected = entries.get(dt)
        if not isinstance(expected, str) or not _HEX64_RE.fullmatch(expected):
            raise EquivalenceProofError(f'snapshot_missing_from_manifest:{dt}')
        if actual_sha != expected:
            raise EquivalenceProofError(
                f'snapshot_manifest_sha_mismatch:{dt}:expected={expected}:actual={actual_sha}'
            )
    return manifest_sha


# ---------------------------------------------------------------------------
# Full Plan & Row Normalization + Bit-Exact Diff (CR Mandatory #3)
# ---------------------------------------------------------------------------

def _validate_finite_recursive(obj: Any, path: str = '$') -> None:
    if type(obj) is bool or obj is None or isinstance(obj, (str, int)):
        return
    if isinstance(obj, float):
        if not math.isfinite(obj):
            raise EquivalenceProofError(f'non_finite_economic_output:{path}={obj!r}')
        return
    if isinstance(obj, dict):
        for k, v in obj.items():
            _validate_finite_recursive(v, f'{path}.{k}')
        return
    if isinstance(obj, list):
        for i, v in enumerate(obj):
            _validate_finite_recursive(v, f'{path}[{i}]')
        return


def extract_full_output(plan: dict[str, Any], output_rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Capture the ENTIRE plan and ENTIRE output_rows for bit-for-bit comparison.

    Excludes ONLY explicitly named pre-certificate source-hash metadata fields
    (`policy_identity`, `plan_id`, `opb.context_identity`, `opb.approved_policy_identity`).
    Every other field — including `cash_weight`, `constraints`, `proof`, `l4_distribution`,
    `promotion_blocked_reason`, `expected_return_owner`, `sealed_execution`, `forbidden_buys`,
    and any future field — is compared bit-for-bit by default.
    """
    if not isinstance(plan, dict) or not isinstance(plan.get('weights'), dict):
        raise EquivalenceProofError('plan_weights_missing')

    norm_plan = deepcopy(plan)
    for k in EXCLUDED_PLAN_TOP_KEYS:
        norm_plan.pop(k, None)
    if isinstance(norm_plan.get('opb'), dict):
        for k in EXCLUDED_PLAN_OPB_KEYS:
            norm_plan['opb'].pop(k, None)

    norm_rows: list[dict[str, Any]] = []
    # Preserve exact row order so any output ordering change is caught (CR r2 suggestion #1).
    for row in output_rows:
        r_copy = deepcopy(row)
        r_copy.pop('_l4_portfolio_plan', None)
        aa = r_copy.get('alpha_allocation')
        if isinstance(aa, dict):
            for k in EXCLUDED_ROW_ALPHA_KEYS:
                aa.pop(k, None)
            oc = aa.get('opb_controller')
            if isinstance(oc, dict):
                for k in EXCLUDED_ROW_OPB_KEYS:
                    oc.pop(k, None)
        norm_rows.append(r_copy)

    full = {'plan': norm_plan, 'rows': norm_rows}
    _validate_finite_recursive(full)
    return full


def bit_exact_diffs(
    old_val: Any,
    new_val: Any,
    path: str = '$',
    *,
    limit: int = MAX_REPORTED_DIFFS,
    out: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Recursive bit-for-bit comparison (IEEE-754 double bit equality; int != bool)."""
    if out is None:
        out = []
    if len(out) >= limit:
        return out

    if type(old_val) is bool or type(new_val) is bool:
        if type(old_val) is not type(new_val) or old_val != new_val:
            out.append({'path': path, 'old': old_val, 'new': new_val})
        return out

    if isinstance(old_val, (int, float)) and isinstance(new_val, (int, float)):
        if type(old_val) is int and type(new_val) is int:
            if old_val != new_val:
                out.append({'path': path, 'old': old_val, 'new': new_val})
            return out
        old_f, new_f = float(old_val), float(new_val)
        if not (math.isfinite(old_f) and math.isfinite(new_f)):
            out.append({'path': path, 'old': repr(old_val), 'new': repr(new_val), 'reason': 'non_finite'})
            return out
        if struct.pack('!d', old_f) != struct.pack('!d', new_f):
            out.append({'path': path, 'old': old_f, 'new': new_f, 'delta': new_f - old_f})
        return out

    if type(old_val) is not type(new_val):
        out.append({'path': path, 'old': repr(old_val)[:120], 'new': repr(new_val)[:120], 'reason': 'type_mismatch'})
        return out

    if isinstance(old_val, dict):
        all_keys = sorted(set(old_val.keys()) | set(new_val.keys()), key=str)
        for k in all_keys:
            if len(out) >= limit:
                break
            child_path = f'{path}.{k}'
            if k not in old_val:
                out.append({'path': child_path, 'old': '<missing>', 'new': '<present>'})
            elif k not in new_val:
                out.append({'path': child_path, 'old': '<present>', 'new': '<missing>'})
            else:
                bit_exact_diffs(old_val[k], new_val[k], child_path, limit=limit, out=out)
        return out

    if isinstance(old_val, list):
        if len(old_val) != len(new_val):
            out.append({'path': f'{path}.length', 'old': len(old_val), 'new': len(new_val)})
            return out
        for idx, (a, b) in enumerate(zip(old_val, new_val)):
            if len(out) >= limit:
                break
            bit_exact_diffs(a, b, f'{path}[{idx}]', limit=limit, out=out)
        return out

    if old_val != new_val:
        out.append({'path': path, 'old': old_val, 'new': new_val})
    return out


# ---------------------------------------------------------------------------
# Scenario Detection (CR Mandatory #2)
# ---------------------------------------------------------------------------

def _detect_day_scenarios(
    *,
    policy: dict[str, Any],
    plan: dict[str, Any],
    halted: bool,
    is_r33: bool,
) -> dict[str, bool]:
    account = (policy.get('runtime') or {}).get('account') or {}
    holdings = account.get('holdings') or []
    targets = plan.get('targets') or {}
    weights = plan.get('weights') or {}
    forbidden_set = set(plan.get('forbidden_buys') or [])

    has_empty_book = len(holdings) == 0
    has_holdings_with_reduction = False
    has_locked_holding = False
    has_forbidden_buy_holding = False

    for sym, t in targets.items():
        if not isinstance(t, dict):
            continue
        cw = float(t.get('current_weight') or 0.0)
        w = float(t.get('weight') or 0.0)
        if cw > WEIGHT_SUPPORT:
            if w < cw - WEIGHT_SUPPORT:
                has_holdings_with_reduction = True
            if t.get('locked') is True:
                has_locked_holding = True
            if sym in forbidden_set:
                has_forbidden_buy_holding = True

    total_weight = sum(float(w) for w in weights.values() if float(w) > WEIGHT_SUPPORT)
    constraints = plan.get('constraints') if isinstance(plan.get('constraints'), dict) else {}
    ep_v2 = constraints.get('excluded_pairs_v2')
    has_corr_excl = isinstance(ep_v2, dict) and int(ep_v2.get('pair_count') or 0) > 0

    return {
        'has_holdings_with_reduction': has_holdings_with_reduction,
        'has_locked_holding': has_locked_holding,
        'has_forbidden_buy_holding': has_forbidden_buy_holding,
        'has_halted_day': halted,
        'has_non_halted_day': (not halted) and (total_weight > WEIGHT_SUPPORT),
        'has_correlation_exclusion': has_corr_excl,
        'has_empty_book': has_empty_book,
        'has_r33_model': is_r33,
    }


# ---------------------------------------------------------------------------
# Isolated Subprocess Worker
# ---------------------------------------------------------------------------

def _collect_runtime_environment() -> dict[str, Any]:
    numpy_ver = scipy_ver = highs_ver = None
    try:
        import numpy as np
        numpy_ver = getattr(np, '__version__', None)
    except Exception:
        pass
    try:
        import scipy
        scipy_ver = getattr(scipy, '__version__', None)
        try:
            from scipy.optimize._highs import _highs_wrapper  # noqa: F401
            highs_ver = f'scipy-{scipy_ver}-bundled-highs'
        except Exception:
            highs_ver = None
    except Exception:
        pass
    return {
        'python_version': platform.python_version(),
        'platform': platform.platform(),
        'system': platform.system(),
        'machine': platform.machine(),
        'numpy_version': numpy_ver,
        'scipy_version': scipy_ver,
        'highs_version': highs_ver,
        'blas_threads': {
            'OPENBLAS_NUM_THREADS': os.environ.get('OPENBLAS_NUM_THREADS'),
            'OMP_NUM_THREADS': os.environ.get('OMP_NUM_THREADS'),
            'VECLIB_MAXIMUM_THREADS': os.environ.get('VECLIB_MAXIMUM_THREADS'),
            'MKL_NUM_THREADS': os.environ.get('MKL_NUM_THREADS'),
        },
        'in_controller_container': Path('/.dockerenv').exists() or Path('/app/runtime-versions.json').is_file(),
    }


def _run_worker_in_process(
    *,
    code_root: Path,
    snapshot_paths: list[Path],
    policy_overlay: dict[str, Any],
    tabpack_dir: Path | None,
    trace_files: list[str],
    out_file: Path,
) -> None:
    """Subprocess entrypoint: load ONLY `code_root/ml-controller`, solve all dates x arms."""
    if hasattr(os, 'nice'):
        try:
            os.nice(19)
        except OSError:
            pass
    for _env_key in ('OPENBLAS_NUM_THREADS', 'OMP_NUM_THREADS', 'VECLIB_MAXIMUM_THREADS', 'MKL_NUM_THREADS'):
        os.environ[_env_key] = '1'
    os.environ.setdefault('GCS_BUCKET_NAME', 'stockvision-models')

    ml_ctrl = str((code_root / 'ml-controller').resolve())
    sys.path = [ml_ctrl, *[p for p in sys.path if Path(p or '.').resolve() != Path(ml_ctrl)]]

    # Install lightweight filtered line tracer BEFORE importing services.* so module-level
    # lines and function bodies inside changed allocator files are both recorded.
    target_path_to_name: dict[str, str] = {}
    executed_lines: dict[str, set[int]] = {}
    for fname in trace_files:
        abs_fp = str((code_root / SERVICES_PREFIX / fname).resolve())
        target_path_to_name[abs_fp] = fname
        executed_lines[fname] = set()

    _trace_fn = None
    if target_path_to_name:
        filename_cache: dict[str, set[int] | None] = {}

        def _trace_dispatch(frame, event, arg):
            if event == 'call':
                fn = frame.f_code.co_filename
                if fn in filename_cache:
                    hit_set = filename_cache[fn]
                else:
                    name = target_path_to_name.get(os.path.realpath(fn)) if fn.endswith('.py') else None
                    hit_set = executed_lines[name] if name is not None else None
                    filename_cache[fn] = hit_set
                if hit_set is None:
                    return None
                hit_set.add(frame.f_lineno)

                def _local_trace(f, ev, a):
                    if ev == 'line':
                        hit_set.add(f.f_lineno)
                    return _local_trace

                return _local_trace
            return None

        _trace_fn = _trace_dispatch
        # Do NOT enable sys.settrace during module imports: only call-time execution counts.

    try:
        from services import l4_distribution_runtime, l4_tabpack_weights as official_tp
        from services.l4_distribution_runtime import distribution_policy_identity
        from services.l4_opb_arm_replay import ARM_SOLVE_FAILURES
        from services.l4_opb_selection import arm_policies, is_v2, risk_envelope
        try:
            from services.l4_opb_selection import is_v3
        except ImportError:
            def is_v3(p):
                return bool(is_v2(p) and (p.get('opb') or {}).get('schema_version') == 'l4-opb-selection-arms-v3')
        try:
            from services.l4_opb_arm_replay import _counterfactual_runtime
        except ImportError:
            def _counterfactual_runtime(runtime, counterfactual):
                out = deepcopy(runtime)
                limits = out['account']['risk_limits']
                limits.update(
                    exposure_cap=float(counterfactual['reference_exposure_cap']),
                    name_cap=float(counterfactual['reference_name_cap']),
                    buys_halted=False,
                )
                return out
        try:
            from services.l3_equal_weight_bundle import is_r33_bundle
        except ImportError:
            def is_r33_bundle(bundle):
                return bool(isinstance(bundle, dict) and bundle.get('r33_model'))

        # STRICT ZERO-NETWORK: always override official_tp._load so GCS is NEVER touched.
        tabpack_loaded_sha256: dict[str, str] = {}
        tp_root = tabpack_dir.resolve() if tabpack_dir is not None else None

        @lru_cache(maxsize=16)
        def _strict_local_tp(_bucket: str, path: str, sha: str, size: int):
            if tp_root is None:
                raise EquivalenceProofError(f'tabpack_dir_required_for_local_proof:{sha}')
            local_fp = tp_root / f'{sha}.npz'
            if not local_fp.is_file():
                raise EquivalenceProofError(f'tabpack_local_file_missing:{local_fp.name}')
            raw_npz = local_fp.read_bytes()
            tabpack_loaded_sha256[sha] = _sha256_bytes(raw_npz)
            return official_tp.decode(raw_npz, {'path': path, 'sha256': sha, 'bytes': size})

        official_tp._load = _strict_local_tp

        results: dict[str, Any] = {
            'environment': _collect_runtime_environment(),
            'dates': {},
            'file_digests': {},
            'dateless_digests': {},
            'day_meta': {},
            'tabpack_files_sha256': tabpack_loaded_sha256,
            'expected_arm_ids': None,
        }

        slot_dir = out_file.parent / f'{out_file.stem}_slots'
        slot_dir.mkdir(parents=True, exist_ok=True)
        # Pause tracing after imports; re-enable around service calls only so 40 MB snapshot
        # deepcopy / JSON canonicalization never incur per-call Python trace overhead.
        if _trace_fn is not None:
            sys.settrace(None)

        with warnings.catch_warnings():
            warnings.simplefilter('ignore', RuntimeWarning)
            for snap_path in snapshot_paths:
                signal_date, inputs, file_sha, dateless_sha = load_snapshot_file(snap_path)
                if signal_date in results['dates']:
                    raise EquivalenceProofError(f'duplicate_snapshot_date:{signal_date}')
                if dateless_sha in results['dateless_digests'].values():
                    raise EquivalenceProofError(f'duplicate_snapshot_content:{signal_date}')
                results['file_digests'][signal_date] = file_sha
                results['dateless_digests'][signal_date] = dateless_sha

                recs = inputs['recommendations']
                history = inputs['return_history']
                frozen_pol = inputs['l4Distribution']
                reward_ledger = inputs.get('opb_reward_ledger') or []

                # Apply mandatory policy overlay
                if 'l4Distribution' in policy_overlay and isinstance(policy_overlay['l4Distribution'], dict):
                    base_pol = deepcopy(policy_overlay['l4Distribution'])
                    policy = {
                        **base_pol,
                        'runtime': deepcopy(frozen_pol['runtime']),
                        'artifact': deepcopy(frozen_pol['artifact']),
                    }
                elif 'schema_version' in policy_overlay and 'arms' in policy_overlay:
                    policy = deepcopy(frozen_pol)
                    policy['opb'] = deepcopy(policy_overlay)
                else:
                    policy = {
                        **deepcopy(policy_overlay),
                        'runtime': deepcopy(frozen_pol['runtime']),
                        'artifact': deepcopy(frozen_pol['artifact']),
                    }

                if _trace_fn is not None:
                    sys.settrace(_trace_fn)
                try:
                    if not is_v2(policy) or not is_v3(policy):
                        raise EquivalenceProofError(f'policy_must_be_opb_v3:{signal_date}')

                    configured_arm_ids = [
                        str(a['id']) for a in ((policy.get('opb') or {}).get('arms') or []) if isinstance(a, dict)
                    ]
                    if not configured_arm_ids or 'base' not in configured_arm_ids:
                        raise EquivalenceProofError(f'policy_v3_arms_incomplete:{signal_date}')

                    l3_id = policy['runtime']['l3_identity']
                    policy['opb'] = {
                        **(policy.get('opb') or {}),
                        'approved_policy_identity': distribution_policy_identity(policy, l3_id),
                    }
                    account = policy['runtime']['account']
                    limits = account.get('risk_limits') or {}
                    halted = (limits.get('exposure_cap') == 0) or bool(limits.get('buys_halted'))
                    is_r33 = bool(is_r33_bundle(policy.get('artifact')))

                    run_variants: list[tuple[str, dict[str, Any], bool]] = [('live', policy, halted)]
                    cf_cfg = (policy.get('opb') or {}).get('inert_counterfactual') or {}
                    if halted and cf_cfg.get('enabled') is True:
                        cf_policy = deepcopy(policy)
                        cf_policy['runtime'] = _counterfactual_runtime(policy['runtime'], cf_cfg)
                        run_variants.append(('counterfactual_inert', cf_policy, False))
                finally:
                    if _trace_fn is not None:
                        sys.settrace(None)

                day_out: dict[str, Any] = {}
                day_scenarios = {k: False for k in REQUIRED_SCENARIOS}
                if halted:
                    day_scenarios['has_halted_day'] = True
                if len(account.get('holdings') or []) == 0:
                    day_scenarios['has_empty_book'] = True
                if is_r33:
                    day_scenarios['has_r33_model'] = True

                for variant_label, variant_pol, variant_halted in run_variants:
                    v_acct = variant_pol['runtime']['account']
                    if _trace_fn is not None:
                        sys.settrace(_trace_fn)
                    try:
                        arms = arm_policies(variant_pol, risk_envelope(v_acct, float(v_acct['nav'])))
                    finally:
                        if _trace_fn is not None:
                            sys.settrace(None)
                    resolved_arm_ids = [str(a['id']) for a in arms]
                    if set(resolved_arm_ids) != set(configured_arm_ids):
                        raise EquivalenceProofError(
                            f'arm_list_mismatch:{signal_date}:configured={configured_arm_ids}:resolved={resolved_arm_ids}'
                        )
                    if results['expected_arm_ids'] is None:
                        results['expected_arm_ids'] = sorted(configured_arm_ids)

                    for arm_id in resolved_arm_ids:
                        slot_key = arm_id if variant_label == 'live' else f'{arm_id}@counterfactual_inert'
                        recs_cp = deepcopy(recs)
                        pol_cp = deepcopy(variant_pol)
                        try:
                            if _trace_fn is not None:
                                sys.settrace(_trace_fn)
                            try:
                                out_rows = l4_distribution_runtime.run(
                                    recs_cp,
                                    pol_cp,
                                    return_history=history,
                                    reward_ledger=reward_ledger,
                                    forced_arm=arm_id,
                                )
                            finally:
                                if _trace_fn is not None:
                                    sys.settrace(None)
                            plan = out_rows[0]['_l4_portfolio_plan']
                            full = extract_full_output(plan, out_rows)
                            full_bytes = _canonical_json_bytes(full)
                            full_digest = _sha256_bytes(full_bytes)
                            safe_slot = slot_key.replace('/', '_').replace('@', '__')
                            slot_path = slot_dir / f'{signal_date}__{safe_slot}.json.gz'
                            slot_path.write_bytes(gzip.compress(full_bytes, compresslevel=1))
                            day_out[slot_key] = {
                                'status': 'ok',
                                'arm_id': arm_id,
                                'variant': variant_label,
                                'full_digest': full_digest,
                                'full_path': str(slot_path),
                            }
                            if variant_label == 'live':
                                sc = _detect_day_scenarios(
                                    policy=variant_pol,
                                    plan=plan,
                                    halted=variant_halted,
                                    is_r33=is_r33,
                                )
                                for sk, sv in sc.items():
                                    if sv:
                                        day_scenarios[sk] = True
                            del full, full_bytes, plan, out_rows, recs_cp, pol_cp
                        except ValueError as exc:
                            if arm_id != 'base' and str(exc) in ARM_SOLVE_FAILURES:
                                day_out[slot_key] = {
                                    'status': 'solve_failed',
                                    'arm_id': arm_id,
                                    'variant': variant_label,
                                    'error': str(exc),
                                }
                            else:
                                raise

                results['dates'][signal_date] = day_out
                results['day_meta'][signal_date] = {
                    'halted': halted,
                    'is_r33': is_r33,
                    'scenarios': day_scenarios,
                }
                del recs, history, frozen_pol, inputs, policy
                gc.collect()
    finally:
        if target_path_to_name:
            sys.settrace(None)

    results['executed_lines'] = {k: sorted(v) for k, v in executed_lines.items()}
    _atomic_write_text(out_file, json.dumps(results, sort_keys=True))


def _invoke_isolated_worker(
    *,
    code_root: Path,
    snapshot_paths: list[Path],
    policy_path: Path,
    tabpack_dir: Path | None,
    trace_files: list[str],
    out_file: Path,
) -> dict[str, Any]:
    """Run one revision in a fresh isolated Python subprocess (nice +19, single BLAS thread)."""
    cmd = [
        sys.executable,
        str(Path(__file__).resolve()),
        '--worker-mode',
        '--worker-code-root',
        str(code_root),
        '--worker-out',
        str(out_file),
        '--policy',
        str(policy_path),
    ]
    for sp in snapshot_paths:
        cmd.extend(['--snapshot', str(sp)])
    if tabpack_dir is not None:
        cmd.extend(['--tabpack-dir', str(tabpack_dir)])
    for tf in trace_files:
        cmd.extend(['--worker-trace-file', tf])

    env = {
        **os.environ,
        'OPENBLAS_NUM_THREADS': '1',
        'OMP_NUM_THREADS': '1',
        'VECLIB_MAXIMUM_THREADS': '1',
        'MKL_NUM_THREADS': '1',
        'GCS_BUCKET_NAME': os.environ.get('GCS_BUCKET_NAME', 'stockvision-models'),
    }
    res = subprocess.run(
        cmd,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        raise EquivalenceProofError(
            f'worker_failed(code_root={code_root.name},rc={res.returncode}):'
            f'{(res.stderr or res.stdout).strip()[-800:]}'
        )
    return json.loads(out_file.read_text(encoding='utf-8'))


def compare_worker_outputs(
    old_out: dict[str, Any],
    new_out: dict[str, Any],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Compare all (date, arm/variant) full plans & rows bit-for-bit."""
    old_dates = sorted(old_out.get('dates') or {})
    new_dates = sorted(new_out.get('dates') or {})
    if old_dates != new_dates:
        raise EquivalenceProofError(f'date_set_mismatch:old={old_dates}:new={new_dates}')

    diffs: list[dict[str, Any]] = []
    per_date_digests: dict[str, dict[str, str]] = {}
    per_arm_ok_non_halted: dict[str, int] = {}
    total_arm_runs = 0
    ok_arm_runs = 0
    solve_failed_arm_runs = 0
    non_halted_dates_count = 0
    halted_dates_count = 0

    day_meta = old_out.get('day_meta') or {}
    expected_arms = sorted(old_out.get('expected_arm_ids') or [])
    for a in expected_arms:
        per_arm_ok_non_halted[a] = 0

    for dt in old_dates:
        o_arms = old_out['dates'][dt]
        n_arms = new_out['dates'][dt]
        all_slots = sorted(set(o_arms.keys()) | set(n_arms.keys()))
        per_date_digests[dt] = {}
        is_halted = bool((day_meta.get(dt) or {}).get('halted'))
        if is_halted:
            halted_dates_count += 1
        else:
            non_halted_dates_count += 1

        for slot_key in all_slots:
            total_arm_runs += 1
            if slot_key not in o_arms:
                diffs.append({'date': dt, 'arm_id': slot_key, 'path': '$', 'old': '<missing>', 'new': '<present>'})
                continue
            if slot_key not in n_arms:
                diffs.append({'date': dt, 'arm_id': slot_key, 'path': '$', 'old': '<present>', 'new': '<missing>'})
                continue
            o_entry, n_entry = o_arms[slot_key], n_arms[slot_key]
            if o_entry.get('status') != n_entry.get('status'):
                diffs.append({
                    'date': dt,
                    'arm_id': slot_key,
                    'path': '$.status',
                    'old': o_entry.get('status'),
                    'new': n_entry.get('status'),
                    'old_error': o_entry.get('error'),
                    'new_error': n_entry.get('error'),
                })
                continue
            if o_entry['status'] == 'solve_failed':
                solve_failed_arm_runs += 1
                if o_entry.get('error') != n_entry.get('error'):
                    diffs.append({
                        'date': dt,
                        'arm_id': slot_key,
                        'path': '$.error',
                        'old': o_entry.get('error'),
                        'new': n_entry.get('error'),
                    })
                else:
                    per_date_digests[dt][slot_key] = f"solve_failed:{o_entry.get('error')}"
                continue

            ok_arm_runs += 1
            o_dig = o_entry.get('full_digest') or o_entry.get('economic_digest')
            n_dig = n_entry.get('full_digest') or n_entry.get('economic_digest')
            if (
                'full_path' in o_entry
                and 'full_path' in n_entry
                and isinstance(o_dig, str)
                and _HEX64_RE.fullmatch(o_dig)
                and o_dig == n_dig
            ):
                arm_diffs = []
            else:
                def _load_slot_payload(entry: dict[str, Any]) -> Any:
                    if 'full' in entry:
                        return entry['full']
                    if 'economic' in entry:
                        return entry['economic']
                    return json.loads(gzip.decompress(Path(entry['full_path']).read_bytes()).decode('utf-8'))

                arm_diffs = bit_exact_diffs(_load_slot_payload(o_entry), _load_slot_payload(n_entry), '$')
                if not arm_diffs and o_dig != n_dig:
                    arm_diffs = [{'path': '$.full_digest', 'old': o_dig, 'new': n_dig}]
            for d in arm_diffs:
                if len(diffs) < MAX_REPORTED_DIFFS:
                    diffs.append({'date': dt, 'arm_id': slot_key, **d})
            if not arm_diffs:
                per_date_digests[dt][slot_key] = o_dig
                arm_name = o_entry.get('arm_id', slot_key)
                if not is_halted and o_entry.get('variant', 'live') == 'live':
                    per_arm_ok_non_halted[arm_name] = per_arm_ok_non_halted.get(arm_name, 0) + 1

    summary = {
        'dates_count': len(old_dates),
        'non_halted_dates_count': non_halted_dates_count,
        'halted_dates_count': halted_dates_count,
        'total_arm_runs': total_arm_runs,
        'ok_arm_runs': ok_arm_runs,
        'solve_failed_arm_runs': solve_failed_arm_runs,
        'per_arm_ok_non_halted': per_arm_ok_non_halted,
        'diff_count': len(diffs),
        'per_date_digests': per_date_digests,
    }
    return diffs, summary


def build_certificate(
    *,
    repo: Path,
    policy_source_identity: dict[str, str],
    runtime_source_identity: dict[str, str],
    evidence_fixture_sha256: str,
    proof_receipt_sha256: str,
    tool_sha256: str,
    old_commit: str,
    new_commit: str,
    dates_verified: list[str],
    environment: dict[str, Any],
    policy_sha256: str,
    tabpack_files_sha256: dict[str, str],
    snapshot_manifest_sha256: str | None,
    proof_report_bytes: bytes,
) -> dict[str, Any]:
    """Build and self-verify an `allocator-source-equivalence-v1` certificate."""
    cert: dict[str, Any] = {
        'schema_version': SCHEMA_VERSION,
        'scope': SCOPE,
        'evidence_fixture_sha256': evidence_fixture_sha256,
        'proof_receipt_sha256': proof_receipt_sha256,
        'tool_sha256': tool_sha256,
        'old_commit': old_commit,
        'new_commit': new_commit,
        'dates_verified': sorted(dates_verified),
        'policy_sha256': policy_sha256,
        'tabpack_files_sha256': dict(sorted(tabpack_files_sha256.items())),
        'snapshot_manifest_sha256': snapshot_manifest_sha256,
        'environment': environment,
        'policy_source_identity': dict(sorted(policy_source_identity.items())),
        'runtime_source_identity': dict(sorted(runtime_source_identity.items())),
    }
    sys.path.insert(0, str(REPO_ROOT / 'ci'))
    from repin_static import _apply_allocator_equivalence, verify_allocator_equivalence_proof

    ok, reason = verify_allocator_equivalence_proof(
        cert, proof_report_bytes, repo=repo, rev=new_commit, head_runtime_id=runtime_source_identity
    )
    if not ok:
        raise EquivalenceProofError(f'certificate_proof_self_verification_failed:{reason}')

    cert_bytes = (json.dumps(cert, indent=2, sort_keys=False) + '\n').encode('utf-8')
    resolved = _apply_allocator_equivalence(
        runtime_source_identity, cert_bytes, proof_bytes=proof_report_bytes, repo=repo, rev=new_commit
    )
    if resolved != policy_source_identity:
        raise EquivalenceProofError('certificate_self_verification_failed')
    return cert


def prove_equivalence(
    *,
    repo: Path,
    old_ref: str,
    new_ref: str,
    snapshot_paths: list[Path],
    policy_path: Path | None,
    tabpack_dir: Path | None = None,
    snapshot_manifest: Path | None = None,
    min_dates: int = HARD_MIN_DATES,
    out_report: Path | None = None,
    write_cert: Path | None = None,
) -> dict[str, Any]:
    """Run full old-vs-new bit-exact equivalence proof and optionally emit a candidate cert."""
    # Mandatory #5: remove any stale target cert/report IMMEDIATELY before any check that might raise.
    if write_cert is not None and write_cert.exists():
        write_cert.unlink()
    if out_report is not None and out_report.exists():
        out_report.unlink()

    if min_dates < HARD_MIN_DATES:
        raise EquivalenceProofError(f'min_dates_below_minimum:got={min_dates},hard_min={HARD_MIN_DATES}')
    if policy_path is None or not policy_path.is_file():
        raise EquivalenceProofError('policy_file_required')
    if len(snapshot_paths) < min_dates:
        raise EquivalenceProofError(f'insufficient_snapshots:got={len(snapshot_paths)},min={min_dates}')

    policy_sha256 = _sha256_bytes(policy_path.read_bytes())

    old_id = compute_source_identities(repo, old_ref)
    new_id = compute_source_identities(repo, new_ref)

    # Mandatory #6: certificate emission requires immutable git commits on both sides.
    if write_cert is not None:
        if old_id['kind'] != 'git_rev' or new_id['kind'] != 'git_rev':
            raise EquivalenceProofError('cert_requires_git_commits')
        if snapshot_manifest is None:
            raise EquivalenceProofError('cert_requires_snapshot_manifest')

    # Mandatory #4: refuse if dependency/container definitions differ between old & new.
    dep_files_sha256 = verify_dependency_files_unchanged(repo, old_id, new_id)

    old_keys = set(old_id['runtime_source_identity'].keys())
    new_keys = set(new_id['runtime_source_identity'].keys())
    if old_keys != new_keys:
        raise EquivalenceProofError(
            f'equivalence_source_key_set_changed:'
            f'added={sorted(new_keys - old_keys)},removed={sorted(old_keys - new_keys)}'
        )

    changed_files = sorted(
        k for k in old_keys if old_id['runtime_source_identity'][k] != new_id['runtime_source_identity'][k]
    )

    temp_worktrees: list[Path] = []
    with tempfile.TemporaryDirectory(prefix='sv-alloc-equiv-') as tmp_str:
        tmp = Path(tmp_str)
        try:
            def _materialize(info: dict[str, Any], label: str) -> Path:
                if info['kind'] == 'dir':
                    return Path(info['path'])
                wt_path = tmp / f'wt-{label}'
                _git(repo, 'worktree', 'add', '--detach', str(wt_path), info['commit_sha'])
                temp_worktrees.append(wt_path)
                return wt_path

            old_dir = _materialize(old_id, 'old')
            new_dir = _materialize(new_id, 'new')

            file_analysis = analyze_changed_files_for_coverage(old_dir, new_dir, changed_files)
            trace_files = sorted(name for name, info in file_analysis.items() if info['needs_trace'])

            old_out = _invoke_isolated_worker(
                code_root=old_dir,
                snapshot_paths=snapshot_paths,
                policy_path=policy_path,
                tabpack_dir=tabpack_dir,
                trace_files=trace_files,
                out_file=tmp / 'old_out.json',
            )
            new_out = _invoke_isolated_worker(
                code_root=new_dir,
                snapshot_paths=snapshot_paths,
                policy_path=policy_path,
                tabpack_dir=tabpack_dir,
                trace_files=trace_files,
                out_file=tmp / 'new_out.json',
            )
            diffs, comp_summary = compare_worker_outputs(old_out, new_out)
        finally:
            for wt_path in temp_worktrees:
                subprocess.run(
                    ['git', '-C', str(repo), 'worktree', 'remove', '--force', str(wt_path)],
                    capture_output=True,
                    check=False,
                )
                if wt_path.exists():
                    shutil.rmtree(wt_path, ignore_errors=True)

    # Mandatory #6: validate snapshot SHA manifest (tracked at new_commit when writing cert)
    snapshot_manifest_sha256: str | None = None
    if snapshot_manifest is not None:
        snapshot_manifest_sha256 = validate_snapshot_manifest(
            snapshot_manifest,
            old_out['file_digests'],
            repo=repo,
            require_tracked_at_commit=new_id['commit_sha'] if write_cert is not None else None,
        )

    coverage_ok, coverage_summary = evaluate_coverage_gate(
        file_analysis,
        old_out.get('executed_lines') or {},
        new_out.get('executed_lines') or {},
    )

    # Mandatory #2: aggregate scenario coverage + per-arm non-halted floor
    scenarios_covered = {sc: False for sc in REQUIRED_SCENARIOS}
    for dt_meta in (old_out.get('day_meta') or {}).values():
        for sc, hit in (dt_meta.get('scenarios') or {}).items():
            if hit and sc in scenarios_covered:
                scenarios_covered[sc] = True
    missing_scenarios = [sc for sc in REQUIRED_SCENARIOS if not scenarios_covered[sc]]

    expected_arms = sorted(old_out.get('expected_arm_ids') or [])
    per_arm_ok = comp_summary['per_arm_ok_non_halted']
    arm_floor = min(min_dates, MIN_OK_NON_HALTED_PER_ARM)
    under_covered_arms = [
        arm for arm in expected_arms if int(per_arm_ok.get(arm, 0)) < arm_floor
    ]
    non_halted_ok = comp_summary['non_halted_dates_count'] >= min_dates

    dates_verified = sorted(old_out['dates'].keys())
    fixture_manifest = [
        {
            'date': dt,
            'file_sha256': old_out['file_digests'][dt],
            'arms': sorted(old_out['dates'][dt].keys()),
        }
        for dt in dates_verified
    ]
    evidence_fixture_sha256 = _canonical_digest(fixture_manifest)

    tabpack_files_sha256 = dict(
        sorted({**(old_out.get('tabpack_files_sha256') or {}), **(new_out.get('tabpack_files_sha256') or {})}.items())
    )
    environment = {
        **(new_out.get('environment') or {}),
        'dependency_files_sha256': dep_files_sha256,
    }

    gates = {
        'bit_exact': len(diffs) == 0 and comp_summary['ok_arm_runs'] > 0,
        'coverage_gate': coverage_ok,
        'scenarios_gate': len(missing_scenarios) == 0,
        'non_halted_min_dates_gate': non_halted_ok,
        'per_arm_non_halted_floor_gate': len(under_covered_arms) == 0 and len(expected_arms) > 0,
    }
    if not gates['bit_exact']:
        verdict = 'NOT_EQUIVALENT'
    elif not gates['coverage_gate']:
        verdict = 'CANNOT_PROVE_UNCOVERED_CHANGES'
    elif not (gates['scenarios_gate'] and gates['non_halted_min_dates_gate'] and gates['per_arm_non_halted_floor_gate']):
        verdict = 'INSUFFICIENT_SCENARIOS'
    else:
        verdict = 'EQUIVALENT'

    tool_sha256 = _sha256_bytes(Path(__file__).resolve().read_bytes())

    # Privacy contract (SA Ruling #2): EQUIVALENT report contains zero stock symbols/holdings/perf.
    report: dict[str, Any] = {
        'schema_version': PROOF_SCHEMA_VERSION,
        'generated_at': datetime.now(timezone.utc).isoformat(),
        'tool_sha256': tool_sha256,
        'verdict': verdict,
        'requires_claude_review': True,
        'gates': gates,
        'old_ref': old_ref,
        'old_commit': old_id['commit_sha'],
        'new_ref': new_ref,
        'new_commit': new_id['commit_sha'],
        'changed_allocator_files': changed_files,
        'coverage_gate': coverage_summary,
        'scenarios_covered': scenarios_covered,
        'missing_scenarios': missing_scenarios,
        'under_covered_arms': under_covered_arms,
        'dates_verified': dates_verified,
        'min_dates_required': min_dates,
        'per_arm_non_halted_floor': arm_floor,
        'policy_sha256': policy_sha256,
        'tabpack_files_sha256': tabpack_files_sha256,
        'snapshot_manifest_sha256': snapshot_manifest_sha256,
        'environment': environment,
        'evidence_fixture_sha256': evidence_fixture_sha256,
        'fixture_manifest': fixture_manifest,
        'comparison': comp_summary,
        'diffs': [] if verdict == 'EQUIVALENT' else diffs,
        'old_effective_policy_source_identity_digest': _canonical_digest(old_id['effective_policy_source_identity']),
        'old_runtime_source_identity_digest': _canonical_digest(old_id['runtime_source_identity']),
        'new_runtime_source_identity_digest': _canonical_digest(new_id['runtime_source_identity']),
        'certificate_written': None,
    }
    proof_receipt_sha256 = _canonical_digest(
        {k: v for k, v in report.items() if k not in ('generated_at', 'certificate_written')}
    )
    report['proof_receipt_sha256'] = proof_receipt_sha256

    report_text = json.dumps(report, indent=2) + '\n'
    report_bytes = report_text.encode('utf-8')

    if write_cert is not None and verdict == 'EQUIVALENT':
        assert old_id['commit_sha'] is not None and new_id['commit_sha'] is not None
        cert = build_certificate(
            repo=repo,
            policy_source_identity=old_id['effective_policy_source_identity'],
            runtime_source_identity=new_id['runtime_source_identity'],
            evidence_fixture_sha256=evidence_fixture_sha256,
            proof_receipt_sha256=proof_receipt_sha256,
            tool_sha256=tool_sha256,
            old_commit=old_id['commit_sha'],
            new_commit=new_id['commit_sha'],
            dates_verified=dates_verified,
            environment=environment,
            policy_sha256=policy_sha256,
            tabpack_files_sha256=tabpack_files_sha256,
            snapshot_manifest_sha256=snapshot_manifest_sha256,
            proof_report_bytes=report_bytes,
        )
        _atomic_write_text(write_cert, json.dumps(cert, indent=2) + '\n')
        try:
            cert_display = write_cert.resolve().relative_to(repo.resolve()).as_posix()
        except ValueError:
            cert_display = write_cert.name
        report['certificate_written'] = cert_display
        report_text = json.dumps(report, indent=2) + '\n'

    if out_report is not None:
        _atomic_write_text(out_report, report_text)

    return report


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description='Bit-exact allocator source equivalence proof tool (board#1038)')
    p.add_argument('--repo', type=Path, default=REPO_ROOT, help='Git repository root')
    p.add_argument('--old-ref', help='Baseline git commit (or worktree dir for report-only mode)')
    p.add_argument('--new-ref', help='Candidate git commit (or worktree dir for report-only mode)')
    p.add_argument('--snapshots-dir', type=Path, default=None, help='Directory of fixed frozen snapshot .json/.json.gz files')
    p.add_argument('--snapshot', type=Path, action='append', default=[], help='Explicit fixed snapshot file (repeatable)')
    p.add_argument('--snapshot-manifest', type=Path, default=None, help='Version-controlled snapshot SHA manifest (required for --write-cert)')
    p.add_argument('--policy', type=Path, default=None, help='Mandatory OPB v3 policy JSON')
    p.add_argument('--tabpack-dir', type=Path, default=None, help='Local checksum-verified TabPack weights directory')
    p.add_argument('--min-dates', type=int, default=HARD_MIN_DATES, help=f'Minimum non-halted dates required (hard floor: {HARD_MIN_DATES})')
    p.add_argument('--out-report', type=Path, default=None, help='Write JSON proof receipt to this path')
    p.add_argument('--write-cert', type=Path, default=None, help='Write candidate allocator_source_equivalence.json ONLY on EQUIVALENT')
    # Internal isolated worker flags
    p.add_argument('--worker-mode', action='store_true', help=argparse.SUPPRESS)
    p.add_argument('--worker-code-root', type=Path, default=None, help=argparse.SUPPRESS)
    p.add_argument('--worker-out', type=Path, default=None, help=argparse.SUPPRESS)
    p.add_argument('--worker-trace-file', action='append', default=[], help=argparse.SUPPRESS)
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.worker_mode:
        if args.worker_code_root is None or args.worker_out is None or args.policy is None:
            raise EquivalenceProofError('worker_mode_requires_code_root_out_and_policy')
        policy_overlay = json.loads(args.policy.read_bytes().decode('utf-8'))
        _run_worker_in_process(
            code_root=args.worker_code_root,
            snapshot_paths=list(args.snapshot),
            policy_overlay=policy_overlay,
            tabpack_dir=args.tabpack_dir,
            trace_files=list(args.worker_trace_file),
            out_file=args.worker_out,
        )
        return 0

    # CR r2 Mandatory #3: remove stale cert/report IMMEDIATELY after parse_args(),
    # BEFORE --old-ref checks or discover_snapshots() can fail early.
    if args.write_cert is not None and args.write_cert.exists():
        args.write_cert.unlink()
    if args.out_report is not None and args.out_report.exists():
        args.out_report.unlink()

    if not args.old_ref or not args.new_ref:
        raise SystemExit('--old-ref and --new-ref are required')

    snapshots = discover_snapshots(args.snapshots_dir, list(args.snapshot))
    report = prove_equivalence(
        repo=args.repo,
        old_ref=args.old_ref,
        new_ref=args.new_ref,
        snapshot_paths=snapshots,
        policy_path=args.policy,
        tabpack_dir=args.tabpack_dir,
        snapshot_manifest=args.snapshot_manifest,
        min_dates=args.min_dates,
        out_report=args.out_report,
        write_cert=args.write_cert,
    )
    print(json.dumps({
        'verdict': report['verdict'],
        'gates': report['gates'],
        'changed_allocator_files': report['changed_allocator_files'],
        'dates_verified': report['dates_verified'],
        'missing_scenarios': report['missing_scenarios'],
        'under_covered_arms': report['under_covered_arms'],
        'total_arm_runs': report['comparison']['total_arm_runs'],
        'ok_arm_runs': report['comparison']['ok_arm_runs'],
        'diff_count': report['comparison']['diff_count'],
        'proof_receipt_sha256': report['proof_receipt_sha256'],
        'certificate_written': report['certificate_written'],
    }, indent=2))
    return 0 if report['verdict'] == 'EQUIVALENT' else 1


if __name__ == '__main__':
    raise SystemExit(main())
