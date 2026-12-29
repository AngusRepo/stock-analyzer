"""Static AST + git-blob identity reader for CI re-pin (Card #192 PR A: G1 & G2).

Stdlib-only. Never imports or executes PR code, never checks out PR files to disk.
Reads git objects strictly via `git -c core.hooksPath=/dev/null ls-tree` and
`git -c core.hooksPath=/dev/null cat-file`, verifying regular file modes (`100644`/`100755`,
refusing `120000` symlinks and trees) and strict filename allowlists.

Any parse, schema, mode, or filename violation fails closed with
`StaticIdentityError('static_identity_unparseable', ...)` — never falling back to PR execution.
"""
from __future__ import annotations

import ast
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
from typing import Any

SAFE_SERVICE_FILENAME_RE = re.compile(r'^[A-Za-z0-9_.-]+$')
HEX64_RE = re.compile(r'^[0-9a-f]{64}$')
HEX40_RE = re.compile(r'^[0-9a-f]{40}$')
TW_SYMBOL_KEY_RE = re.compile(r'^\d{4,6}[A-Z]?$')
REGULAR_FILE_MODES = frozenset({'100644', '100755'})
SAFE_GIT_ENV_KEYS = frozenset({'PATH', 'HOME', 'LANG', 'TZ', 'LC_ALL', 'LC_CTYPE', 'TMPDIR'})

SERVICES_PREFIX = 'ml-controller/services/'
ALLOCATOR_MODULE_PATH = SERVICES_PREFIX + 'paired_nav_collection.py'
RECOMMENDATION_MODULE_PATH = SERVICES_PREFIX + 'paired_nav_recommendation_path.py'
EQUIVALENCE_CERT_PATH = SERVICES_PREFIX + 'allocator_source_equivalence.json'
EQUIVALENCE_PROOF_PATH = SERVICES_PREFIX + 'allocator_source_equivalence_proof.json'
NATIVE_SANDBOX_PATH = SERVICES_PREFIX + 'native_paper_sandbox.py'
RETIRED_APPROVAL_PATH = SERVICES_PREFIX + 'strategy_nav_runtime_approval.py'

# Content SHA-256 of the single historical pre-L4 certificate already committed in repo.
# Any other certificate MUST pass full proof-report + git-commit verification (board#1038 CR r2 #4).
LEGACY_HISTORICAL_CERT_SHA256 = '8dd4cf7e08793328525a6e728919f5cf67af84754470c80576bc28228db8d564'
REQUIRED_PROOF_GATES = frozenset({
    'bit_exact',
    'coverage_gate',
    'scenarios_gate',
    'non_halted_min_dates_gate',
    'per_arm_non_halted_floor_gate',
})

PROOF_FORBIDDEN_KEYS = frozenset({
    'weights', 'holdings', 'targets', 'trades', 'symbols', 'symbol',
    'return_history', 'returns', 'pnl', 'nav', 'nav_at_decision',
    'expected_return', 'expected_return_gross', 'sharpe', 'cagr',
    'drawdown', 'allocation_weight', 'current_weight', 'delta_weight',
    'market_value', 'cash_weight', 'row_signals',
})


class StaticIdentityError(RuntimeError):
    """Fail-closed static parsing error; `code` is always `static_identity_unparseable`."""

    def __init__(self, detail: str = '', *, code: str = 'static_identity_unparseable') -> None:
        self.code = code
        self.detail = detail
        super().__init__(f'{code}: {detail}' if detail else code)


def _safe_git_env() -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if k in SAFE_GIT_ENV_KEYS}
    env.setdefault('PATH', '/usr/local/bin:/usr/bin:/bin')
    return env


def _git_run(repo: Path, *args: str) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        ['git', '-c', 'core.hooksPath=/dev/null', '-C', str(repo), *args],
        env=_safe_git_env(),
        capture_output=True,
        check=False,
        timeout=60,
    )


def validate_service_filename(name: Any) -> str:
    """Allow only bare filenames matching `[A-Za-z0-9_.-]+` (no slashes, no `.` or `..`)."""
    if not isinstance(name, str) or name in ('', '.', '..') or not SAFE_SERVICE_FILENAME_RE.fullmatch(name):
        raise StaticIdentityError(f'unsafe_filename:{name!r}')
    return name


def validate_repo_relative_path(rel_path: Any, *, must_start_with: str = '') -> str:
    """Validate a POSIX repo-relative file path without traversal or leading slashes."""
    if not isinstance(rel_path, str) or not rel_path or rel_path.startswith('/') or '\\' in rel_path:
        raise StaticIdentityError(f'unsafe_path:{rel_path!r}')
    parts = rel_path.split('/')
    if any(p in ('', '.', '..') for p in parts):
        raise StaticIdentityError(f'unsafe_path:{rel_path!r}')
    if must_start_with and not rel_path.startswith(must_start_with):
        raise StaticIdentityError(f'path_outside_prefix:{rel_path}')
    return rel_path


def git_path_is_regular_blob(repo: Path, rev: str, rel_path: str) -> bool:
    """Return True iff `rel_path` exists at `rev` as a regular git blob (100644/100755, never symlink)."""
    try:
        clean = validate_repo_relative_path(rel_path)
    except StaticIdentityError:
        return False
    cat_check = _git_run(repo, 'cat-file', '-e', f'{rev}:{clean}')
    if cat_check.returncode != 0:
        return False
    ls_proc = _git_run(repo, 'ls-tree', rev, '--', clean)
    if ls_proc.returncode != 0:
        return False
    lines = [line for line in ls_proc.stdout.decode('utf-8', errors='replace').splitlines() if line]
    if len(lines) != 1:
        return False
    meta, _, entry_path = lines[0].partition('\t')
    parts = meta.split()
    if len(parts) != 3 or entry_path != clean:
        return False
    mode, obj_type, _oid = parts
    return mode in REGULAR_FILE_MODES and obj_type == 'blob'


def read_regular_git_blob(repo: Path, rev: str, rel_path: str) -> bytes:
    """Read raw bytes of a regular git blob at `rev:rel_path`; refuse missing, trees, and symlinks."""
    clean = validate_repo_relative_path(rel_path)
    ls_proc = _git_run(repo, 'ls-tree', rev, '--', clean)
    if ls_proc.returncode != 0:
        raise StaticIdentityError(f'ls_tree_failed:{clean}')
    lines = [line for line in ls_proc.stdout.decode('utf-8', errors='replace').splitlines() if line]
    if len(lines) != 1:
        raise StaticIdentityError(f'blob_missing:{clean}')
    meta, _, entry_path = lines[0].partition('\t')
    parts = meta.split()
    if len(parts) != 3 or entry_path != clean:
        raise StaticIdentityError(f'ls_tree_unexpected:{clean}')
    mode, obj_type, oid = parts
    if mode == '120000':
        raise StaticIdentityError(f'symlink_forbidden:{clean}')
    if mode not in REGULAR_FILE_MODES or obj_type != 'blob':
        raise StaticIdentityError(f'not_regular_blob:{clean}:{mode}:{obj_type}')
    cat_proc = _git_run(repo, 'cat-file', 'blob', oid)
    if cat_proc.returncode != 0:
        raise StaticIdentityError(f'cat_file_failed:{clean}')
    return cat_proc.stdout


def _extract_single_string_tuple_from_function(source_bytes: bytes, func_name: str) -> tuple[str, ...]:
    """Extract the unique pure string-constant tuple inside top-level `func_name`'s body.

    Enforces G1 strictness:
    - Exactly one top-level `def <func_name>(...)` in the module.
    - Exactly one `ast.Tuple` anywhere in `fn.body` (annotations on `fn.returns`/`fn.args` excluded).
    - Tuple must be non-empty and every element must be a bare `ast.Constant` of type `str`
      (rejects `*names`, variable names, f-strings, concatenations, etc.).
    - The function body must also contain a dict comprehension whose generator iterates over
      either that exact tuple or a local variable directly assigned that exact tuple.
    - Every filename must match `[A-Za-z0-9_.-]+` (not `.` or `..`).
    """
    try:
        tree = ast.parse(source_bytes.decode('utf-8'))
    except (UnicodeDecodeError, SyntaxError) as exc:
        raise StaticIdentityError(f'ast_parse_failed:{func_name}:{type(exc).__name__}') from None

    funcs = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == func_name]
    if len(funcs) != 1:
        raise StaticIdentityError(f'function_count:{func_name}:{len(funcs)}')
    fn = funcs[0]

    tuples: list[ast.Tuple] = [
        node
        for stmt in fn.body
        for node in ast.walk(stmt)
        if isinstance(node, ast.Tuple)
    ]
    if len(tuples) != 1:
        raise StaticIdentityError(f'tuple_count:{func_name}:{len(tuples)}')
    tup = tuples[0]
    if not tup.elts:
        raise StaticIdentityError(f'empty_tuple:{func_name}')

    names: list[str] = []
    for elt in tup.elts:
        if not isinstance(elt, ast.Constant) or type(elt.value) is not str:
            raise StaticIdentityError(f'non_string_constant_element:{func_name}:{type(elt).__name__}')
        names.append(validate_service_filename(elt.value))

    # Verify the dict comprehension iterates over this exact tuple (directly or via single simple assignment).
    assigned_name: str | None = None
    for stmt in fn.body:
        if (
            isinstance(stmt, ast.Assign)
            and len(stmt.targets) == 1
            and isinstance(stmt.targets[0], ast.Name)
            and stmt.value is tup
        ):
            assigned_name = stmt.targets[0].id
            break

    dict_comps = [
        node
        for stmt in fn.body
        for node in ast.walk(stmt)
        if isinstance(node, ast.DictComp)
    ]
    bound_to_tuple = False
    for dc in dict_comps:
        if len(dc.generators) == 1:
            gen_iter = dc.generators[0].iter
            if gen_iter is tup or (
                assigned_name is not None and isinstance(gen_iter, ast.Name) and gen_iter.id == assigned_name
            ):
                bound_to_tuple = True
                break
    if not bound_to_tuple:
        raise StaticIdentityError(f'tuple_not_iterated_by_dictcomp:{func_name}')

    return tuple(names)


def _canonical_json_sha256(obj: Any) -> str:
    raw = json.dumps(obj, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('utf-8')
    return hashlib.sha256(raw).hexdigest()


def _find_forbidden_proof_content(obj: Any, path: str = '$') -> str | None:
    """Reject any stock codes, holdings, weights, or performance fields in a committed proof report."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            ks = str(k)
            if ks.lower() in PROOF_FORBIDDEN_KEYS:
                return f'forbidden_key:{path}.{ks}'
            if TW_SYMBOL_KEY_RE.fullmatch(ks):
                return f'forbidden_symbol_key:{path}.{ks}'
            hit = _find_forbidden_proof_content(v, f'{path}.{ks}')
            if hit is not None:
                return hit
    elif isinstance(obj, list):
        for idx, item in enumerate(obj):
            hit = _find_forbidden_proof_content(item, f'{path}[{idx}]')
            if hit is not None:
                return hit
    return None


def _git_commit_exists(repo: Path, commit_sha: str) -> bool:
    proc = _git_run(repo, 'cat-file', '-e', f'{commit_sha}^{{commit}}')
    return proc.returncode == 0


def _git_is_ancestor(repo: Path, ancestor: str, descendant: str) -> bool:
    proc = _git_run(repo, 'merge-base', '--is-ancestor', ancestor, descendant)
    return proc.returncode == 0


def _raw_allocator_runtime_identity_at_commit(repo: Path, rev: str) -> dict[str, str]:
    alloc_src = read_regular_git_blob(repo, rev, ALLOCATOR_MODULE_PATH)
    alloc_names = _extract_single_string_tuple_from_function(alloc_src, 'allocator_runtime_source_identity')
    return {
        name: hashlib.sha256(read_regular_git_blob(repo, rev, SERVICES_PREFIX + name)).hexdigest()
        for name in alloc_names
    }


def _effective_allocator_identity_at_commit(
    repo: Path,
    rev: str,
    *,
    _seen: frozenset[str] = frozenset(),
) -> dict[str, str]:
    resolved_rev = _git_run(repo, 'rev-parse', '--verify', f'{rev}^{{commit}}').stdout.decode('utf-8').strip()
    actual = _raw_allocator_runtime_identity_at_commit(repo, resolved_rev)
    if resolved_rev in _seen:
        return actual
    cert_bytes = _read_optional_regular_git_blob(repo, resolved_rev, EQUIVALENCE_CERT_PATH)
    if cert_bytes is None:
        return actual
    proof_bytes = _read_optional_regular_git_blob(repo, resolved_rev, EQUIVALENCE_PROOF_PATH)
    return _apply_allocator_equivalence(
        actual,
        cert_bytes,
        proof_bytes=proof_bytes,
        repo=repo,
        rev=resolved_rev,
        _seen=_seen | {resolved_rev},
    )


def verify_allocator_equivalence_proof(
    certificate: dict[str, Any],
    proof_bytes: bytes | None,
    *,
    repo: Path | None = None,
    rev: str | None = None,
    head_runtime_id: dict[str, str] | None = None,
    _seen: frozenset[str] = frozenset(),
) -> tuple[bool, str]:
    """Verify co-committed proof report matches certificate SHA, commits, gates, and git identities.

    Data-only (stdlib JSON/hashlib + read-only git). Returns `(True, 'ok')` or `(False, reason)`.
    """
    if proof_bytes is None:
        return False, 'proof_report_missing'
    try:
        report = json.loads(proof_bytes.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return False, 'proof_report_invalid_json'
    if not isinstance(report, dict):
        return False, 'proof_report_not_object'
    if report.get('schema_version') != 'allocator-source-equivalence-proof-v1':
        return False, 'proof_report_schema_invalid'
    if report.get('verdict') != 'EQUIVALENT':
        return False, f"proof_report_verdict_not_equivalent:{report.get('verdict')}"
    if report.get('diffs') != []:
        return False, 'proof_report_has_diffs'

    gates = report.get('gates')
    if (
        not isinstance(gates, dict)
        or set(gates.keys()) != REQUIRED_PROOF_GATES
        or any(gates[k] is not True for k in REQUIRED_PROOF_GATES)
    ):
        return False, 'proof_report_gates_invalid'

    cert_receipt = certificate.get('proof_receipt_sha256')
    rep_receipt = report.get('proof_receipt_sha256')
    if not isinstance(cert_receipt, str) or not HEX64_RE.fullmatch(cert_receipt):
        return False, 'cert_proof_receipt_sha256_invalid'
    if rep_receipt != cert_receipt:
        return False, 'proof_receipt_sha256_mismatch'
    recomputed = _canonical_json_sha256(
        {k: v for k, v in report.items() if k not in ('generated_at', 'certificate_written', 'proof_receipt_sha256')}
    )
    if recomputed != cert_receipt:
        return False, 'proof_receipt_sha256_tampered'

    if 'tool_sha256' in certificate or 'tool_sha256' in report:
        c_tool = certificate.get('tool_sha256')
        r_tool = report.get('tool_sha256')
        if not isinstance(c_tool, str) or not HEX64_RE.fullmatch(c_tool) or r_tool != c_tool:
            return False, 'tool_sha256_mismatch'

    for commit_key in ('old_commit', 'new_commit'):
        c_val = certificate.get(commit_key)
        r_val = report.get(commit_key)
        if not isinstance(c_val, str) or not HEX40_RE.fullmatch(c_val):
            return False, f'cert_{commit_key}_invalid'
        if r_val != c_val:
            return False, f'{commit_key}_mismatch'

    cert_fixture = certificate.get('evidence_fixture_sha256')
    if not isinstance(cert_fixture, str) or not HEX64_RE.fullmatch(cert_fixture):
        return False, 'cert_evidence_fixture_sha256_invalid'
    if report.get('evidence_fixture_sha256') != cert_fixture:
        return False, 'evidence_fixture_sha256_mismatch'

    policy_id = certificate.get('policy_source_identity')
    runtime_id = certificate.get('runtime_source_identity')
    if not isinstance(policy_id, dict) or not isinstance(runtime_id, dict):
        return False, 'cert_identities_missing'
    if report.get('old_effective_policy_source_identity_digest') != _canonical_json_sha256(policy_id):
        return False, 'policy_source_identity_digest_mismatch'
    if report.get('new_runtime_source_identity_digest') != _canonical_json_sha256(runtime_id):
        return False, 'runtime_source_identity_digest_mismatch'

    leak = _find_forbidden_proof_content(report)
    if leak is not None:
        return False, f'proof_report_privacy_violation:{leak}'

    # Git commit & 45-file identity cross-check (CR r2 Mandatory #4)
    if repo is not None:
        old_commit = str(certificate['old_commit'])
        new_commit = str(certificate['new_commit'])
        if not _git_commit_exists(repo, old_commit):
            return False, f'old_commit_not_found:{old_commit}'
        if not _git_commit_exists(repo, new_commit):
            return False, f'new_commit_not_found:{new_commit}'
        if rev is not None and not _git_is_ancestor(repo, new_commit, rev):
            return False, f'new_commit_not_ancestor_of_rev:{new_commit}'
        try:
            actual_new_runtime = _raw_allocator_runtime_identity_at_commit(repo, new_commit)
        except StaticIdentityError as exc:
            return False, f'new_commit_runtime_unreadable:{exc.detail}'
        if actual_new_runtime != runtime_id:
            return False, 'new_commit_runtime_identity_mismatch'

        try:
            actual_old_effective = _effective_allocator_identity_at_commit(repo, old_commit, _seen=_seen)
        except StaticIdentityError as exc:
            return False, f'old_commit_identity_unreadable:{exc.detail}'
        if actual_old_effective != policy_id:
            return False, 'old_commit_policy_identity_mismatch'

        check_head_runtime = head_runtime_id
        if check_head_runtime is None and rev is not None:
            try:
                check_head_runtime = _raw_allocator_runtime_identity_at_commit(repo, rev)
            except StaticIdentityError as exc:
                return False, f'head_runtime_unreadable:{exc.detail}'
        if check_head_runtime is not None and check_head_runtime != runtime_id:
            return False, 'head_runtime_identity_mismatch'

    return True, 'ok'


def _read_optional_regular_git_blob(repo: Path, rev: str, rel_path: str) -> bytes | None:
    try:
        return read_regular_git_blob(repo, rev, rel_path)
    except StaticIdentityError as exc:
        if 'blob_missing:' in exc.detail:
            return None
        raise


def _apply_allocator_equivalence(
    actual: dict[str, str],
    cert_bytes: bytes,
    *,
    proof_bytes: bytes | None = None,
    repo: Path | None = None,
    rev: str | None = None,
    _seen: frozenset[str] = frozenset(),
) -> dict[str, str]:
    """Apply `allocator_source_equivalence.json` data-only, matching `allocator_source_identity()`.

    Every certificate except the exact legacy pre-L4 historical file (`LEGACY_HISTORICAL_CERT_SHA256`)
    MUST carry a matching, verified co-committed proof report; any missing/mismatched/forged proof
    treats the certificate as absent (returns `actual`).
    """
    try:
        certificate = json.loads(cert_bytes.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise StaticIdentityError('equivalence_certificate_invalid_json') from None

    if not isinstance(certificate, dict):
        raise StaticIdentityError('equivalence_certificate_not_object')
    if (
        certificate.get('schema_version') != 'allocator-source-equivalence-v1'
        or certificate.get('scope') != 'frozen_allocation_economics_unchanged'
    ):
        raise StaticIdentityError('equivalence_certificate_schema_invalid')

    runtime_id = certificate.get('runtime_source_identity')
    policy_id = certificate.get('policy_source_identity')
    if not isinstance(runtime_id, dict) or not runtime_id or not isinstance(policy_id, dict) or not policy_id:
        raise StaticIdentityError('equivalence_certificate_identities_missing')
    if set(policy_id.keys()) != set(runtime_id.keys()):
        raise StaticIdentityError('equivalence_certificate_key_mismatch')

    for mapping_name, mapping in (('policy_source_identity', policy_id), ('runtime_source_identity', runtime_id)):
        for k, v in mapping.items():
            validate_service_filename(k)
            if not isinstance(v, str) or not HEX64_RE.fullmatch(v):
                raise StaticIdentityError(f'equivalence_certificate_digest_invalid:{mapping_name}')

    if actual != runtime_id:
        return actual

    if hashlib.sha256(cert_bytes).hexdigest() == LEGACY_HISTORICAL_CERT_SHA256:
        return dict(policy_id)

    ok, _reason = verify_allocator_equivalence_proof(
        certificate,
        proof_bytes,
        repo=repo,
        rev=rev,
        head_runtime_id=actual,
        _seen=_seen,
    )
    if not ok:
        return actual

    return dict(policy_id)


def static_source_identities(repo: Path, rev: str) -> dict[str, dict[str, str]]:
    """Statically compute allocator & L3 source identities from git blobs at `rev` (G1).

    Reads only git blobs (no checkout, no import, no PR execution).
    """
    resolved_rev = _git_run(repo, 'rev-parse', '--verify', f'{rev}^{{commit}}').stdout.decode('utf-8').strip()
    alloc_actual = _raw_allocator_runtime_identity_at_commit(repo, resolved_rev)
    cert_bytes = read_regular_git_blob(repo, resolved_rev, EQUIVALENCE_CERT_PATH)
    proof_bytes = _read_optional_regular_git_blob(repo, resolved_rev, EQUIVALENCE_PROOF_PATH)
    allocator_identity = _apply_allocator_equivalence(
        alloc_actual,
        cert_bytes,
        proof_bytes=proof_bytes,
        repo=repo,
        rev=resolved_rev,
        _seen=frozenset({resolved_rev}),
    )

    rec_src = read_regular_git_blob(repo, rev, RECOMMENDATION_MODULE_PATH)
    rec_names = _extract_single_string_tuple_from_function(rec_src, 'recommendation_source_identity')
    rec_identity = {
        name: hashlib.sha256(read_regular_git_blob(repo, rev, SERVICES_PREFIX + name)).hexdigest()
        for name in rec_names
    }

    return {
        'allocator_source_identity': allocator_identity,
        'l3_inference_source_identity': rec_identity,
    }


def _extract_optional_rescore_path(sandbox_bytes: bytes) -> str | None:
    """Extract optional legacy `rescore` path from `native_execution_identity()` AST, or None."""
    try:
        tree = ast.parse(sandbox_bytes.decode('utf-8'))
    except (UnicodeDecodeError, SyntaxError) as exc:
        raise StaticIdentityError(f'ast_parse_failed:native_execution_identity:{type(exc).__name__}') from None

    funcs = [
        node for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == 'native_execution_identity'
    ]
    if len(funcs) != 1:
        raise StaticIdentityError(f'function_count:native_execution_identity:{len(funcs)}')

    fn = funcs[0]
    for stmt in fn.body:
        for sub in ast.walk(stmt):
            if isinstance(sub, ast.Dict):
                for key, value in zip(sub.keys, sub.values):
                    if isinstance(key, ast.Constant) and key.value == 'rescore':
                        found: list[str] = []
                        for inner in ast.walk(value):
                            if (
                                isinstance(inner, ast.Constant)
                                and type(inner.value) is str
                                and inner.value.endswith('.py')
                            ):
                                found.append(inner.value)
                        if len(found) != 1:
                            raise StaticIdentityError('native_rescore_path_unparseable')
                        rel = found[0].lstrip('/')
                        full_rel = rel if rel.startswith('ml-controller/') else 'ml-controller/' + rel
                        return validate_repo_relative_path(full_rel, must_start_with='ml-controller/')
    return None


def static_native_execution_parts(
    repo: Path,
    rev: str,
    *,
    bundle_sha256: str,
) -> dict[str, Any]:
    """Statically compute the `native_execution_identity()` digest payload dict at `rev` (G2)."""
    if not isinstance(bundle_sha256, str) or not HEX64_RE.fullmatch(bundle_sha256):
        raise StaticIdentityError('invalid_bundle_sha256')

    sandbox_bytes = read_regular_git_blob(repo, rev, NATIVE_SANDBOX_PATH)
    pipeline_names = _extract_single_string_tuple_from_function(sandbox_bytes, 'native_execution_identity')
    pipeline = {
        name: hashlib.sha256(read_regular_git_blob(repo, rev, SERVICES_PREFIX + name)).hexdigest()
        for name in pipeline_names
    }
    parts: dict[str, Any] = {
        'bundle': bundle_sha256,
        'private_host': hashlib.sha256(sandbox_bytes).hexdigest(),
        'pipeline': pipeline,
    }
    rescore_path = _extract_optional_rescore_path(sandbox_bytes)
    if rescore_path is not None:
        rescore_bytes = read_regular_git_blob(repo, rev, rescore_path)
        parts['rescore'] = hashlib.sha256(rescore_bytes).hexdigest()
    return parts


def _eval_strict_constant_value(node: ast.AST) -> Any:
    """Strictly evaluate JSON-safe AST constants (Constant primitives, Dict with str keys, List)."""
    if isinstance(node, ast.Constant):
        if node.value is None or type(node.value) in (str, int, float, bool):
            return node.value
        raise StaticIdentityError(f'non_primitive_constant:{type(node.value).__name__}')
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.USub, ast.UAdd)) and isinstance(node.operand, ast.Constant):
        if type(node.operand.value) in (int, float):
            return -node.operand.value if isinstance(node.op, ast.USub) else +node.operand.value
        raise StaticIdentityError('invalid_unary_constant')
    if isinstance(node, ast.Dict):
        out: dict[str, Any] = {}
        for k, v in zip(node.keys, node.values):
            if k is None or not isinstance(k, ast.Constant) or type(k.value) is not str:
                raise StaticIdentityError('non_string_dict_key')
            out[k.value] = _eval_strict_constant_value(v)
        return out
    if isinstance(node, ast.List):
        return [_eval_strict_constant_value(elt) for elt in node.elts]
    raise StaticIdentityError(f'non_constant_ast_node:{type(node).__name__}')


def _extract_top_level_constant_dict(tree: ast.Module, var_name: str, *, required: bool = False) -> dict[str, Any]:
    """Extract a top-level constant dict assignment (`VAR = {...}`) via AST only."""
    matches: list[ast.AST] = []
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign):
            for target in stmt.targets:
                if isinstance(target, ast.Name) and target.id == var_name:
                    matches.append(stmt.value)
        elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.target.id == var_name:
            if stmt.value is None:
                raise StaticIdentityError(f'unassigned_constant:{var_name}')
            matches.append(stmt.value)
    if not matches:
        if required:
            raise StaticIdentityError(f'missing_constant:{var_name}')
        return {}
    if len(matches) != 1:
        raise StaticIdentityError(f'duplicate_constant:{var_name}:{len(matches)}')
    val_node = matches[0]
    if not isinstance(val_node, ast.Dict):
        raise StaticIdentityError(f'constant_not_dict:{var_name}:{type(val_node).__name__}')
    parsed = _eval_strict_constant_value(val_node)
    assert isinstance(parsed, dict)
    return parsed


def static_retired_constants(repo: Path, rev: str) -> tuple[dict[str, Any], dict[str, Any]]:
    """Statically parse `RETIRED_EXECUTION_VARIABLES` and `RETIRED_FROZEN_KV` from PR git blob (G2)."""
    raw = read_regular_git_blob(repo, rev, RETIRED_APPROVAL_PATH)
    try:
        tree = ast.parse(raw.decode('utf-8'))
    except (UnicodeDecodeError, SyntaxError) as exc:
        raise StaticIdentityError(f'ast_parse_failed:retired_constants:{type(exc).__name__}') from None
    retired_vars = _extract_top_level_constant_dict(tree, 'RETIRED_EXECUTION_VARIABLES', required=True)
    retired_frozen = _extract_top_level_constant_dict(tree, 'RETIRED_FROZEN_KV', required=True)
    return retired_vars, retired_frozen
