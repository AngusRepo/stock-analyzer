"""#663-C1: Modal dependency lock artifacts manager & Colab uv pinned-venv builder.

Design invariants (SPEC §2.3, §5.1 G-A0, Wei 2026-12-18 AQ):
- Aligns strictly to C0's `modal_lock.txt` (actual Modal dependency image versions,
  NOT drifted `requirements.txt` pins — drift is tracked separately in #774).
- Never uses Colab's system Python 3.13; creates a dedicated `uv` venv pinned to
  Python 3.12.10 with exact package versions (including all 15 `nvidia-*` wheels).
- Fails closed on any lock checksum mismatch, malformed lock line, or `modal_app.py`
  `Image.from_id(...)` drift vs `lock_receipt.json`.
"""
from __future__ import annotations

import argparse
import ast
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from typing import Any, Mapping, Sequence

DEFAULT_LOCK_DIR = Path(__file__).resolve().parent / "lock"
DEFAULT_LOCK_FILE = DEFAULT_LOCK_DIR / "modal_lock.txt"
DEFAULT_LOCK_SHA256_FILE = DEFAULT_LOCK_DIR / "lock.sha256"
DEFAULT_LOCK_RECEIPT_FILE = DEFAULT_LOCK_DIR / "lock_receipt.json"

DEFAULT_PYTHON_VERSION = "3.12.10"
DEFAULT_UV_VERSION = "0.7.19"
REQUIRED_GPU_NAME = "NVIDIA L4"

# Matches ml-service/modal_app.py:139-143 `.env({...})` exactly.
REQUIRED_MODAL_ENV_VARS: dict[str, str] = {
    "PYTHONHASHSEED": "42",
    "CUBLAS_WORKSPACE_CONFIG": ":4096:8",
    "TORCH_FLOAT32_MATMUL_PRECISION": "high",
}

# Separate non-ML Modal images explicitly whitelisted to call `.env({...})` in
# `ml-service/modal_app.py`. Any other `.env(...)` call anywhere in `modal_app.py`
# (e.g., an extra `.env(...)` chained on `image = (dependency_image ...)` or extra
# keys smuggled into `tabpack_image`) fails closed.
ALLOWED_NON_ML_IMAGE_ENV_VARS: dict[str, dict[str, str]] = {
    "tabpack_image": {
        "STOCKVISION_TABPACK_ROOT": "/opt/tabpack",
    },
}

# Hardcoded in code per #695 SPEC: ONLY non-runtime packaging/bootstrap tools may differ
# between Modal image freeze and Colab venv freeze; zero ML/CUDA/numerical packages allowed.
NON_RUNTIME_PACKAGE_WHITELIST: frozenset[str] = frozenset({
    "pip",
    "setuptools",
    "wheel",
    "uv",
})

# Two-stage deterministic install order matching ml-service/Dockerfile & ci/run_suite.sh:
# `scikit-learn-extra==0.3.0` builds from sdist against pinned NumPy 1.26 / Cython / SciPy.
BOOTSTRAP_BUILD_PACKAGES: tuple[str, ...] = (
    "pip",
    "setuptools",
    "wheel",
    "numpy",
    "cython",
    "scipy",
)
NO_BUILD_ISOLATION_PACKAGES: tuple[str, ...] = (
    "scikit-learn-extra",
)

_PEP503_RE = re.compile(r"[-_.]+")
_PIN_LINE_RE = re.compile(r"^([A-Za-z0-9][A-Za-z0-9._-]*)\s*==\s*([A-Za-z0-9.+!_-]+)$")
_SHA256_LINE_RE = re.compile(r"^([0-9a-fA-F]{64})(?:\s+\*?(.+))?$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


class LockError(RuntimeError):
    """Fail-closed error raised on any lock, receipt, Image.from_id, or venv-build failure."""


def canonicalize_pkg_name(name: str) -> str:
    """PEP 503 normalized package name."""
    cleaned = str(name or "").strip()
    if not cleaned:
        raise LockError("empty_package_name")
    return _PEP503_RE.sub("-", cleaned).lower()


def parse_lock_text(text: str, *, source: str = "<lock>") -> dict[str, str]:
    """Parse exact `name==version` lock lines into `{canonical_name: version}` (fail-closed)."""
    packages: dict[str, str] = {}
    for lineno, raw_line in enumerate(text.splitlines(), start=1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        match = _PIN_LINE_RE.fullmatch(line)
        if not match:
            raise LockError(f"malformed_lock_line:{source}:{lineno}:{line!r}")
        raw_name, version = match.group(1), match.group(2)
        canon = canonicalize_pkg_name(raw_name)
        if canon in packages:
            raise LockError(
                f"duplicate_lock_package:{source}:{lineno}:{canon}:{packages[canon]}!={version}"
            )
        packages[canon] = version
    if not packages:
        raise LockError(f"empty_lock_file:{source}")
    return packages


def parse_lock_file(lock_path: Path) -> dict[str, str]:
    """Read and parse a `modal_lock.txt` file (fail-closed)."""
    path = Path(lock_path)
    if not path.is_file():
        raise LockError(f"lock_file_missing:{path}")
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise LockError(f"lock_file_unreadable:{path}:{exc}") from exc
    return parse_lock_text(text, source=str(path))


def compute_lock_sha256(lock_path: Path) -> str:
    """Compute SHA-256 hex digest of a lock file."""
    path = Path(lock_path)
    if not path.is_file():
        raise LockError(f"lock_file_missing:{path}")
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def write_lock_sha256(lock_path: Path, sha_path: Path) -> str:
    """Write `<sha256>  <filename>\\n` atomically and return the hex digest."""
    digest = compute_lock_sha256(lock_path)
    out = Path(sha_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.parent / f".{out.name}.tmp"
    tmp.write_text(f"{digest}  {Path(lock_path).name}\n", encoding="utf-8")
    tmp.replace(out)
    return digest


def verify_lock_sha256(
    lock_path: Path,
    sha_path: Path | None = None,
    *,
    expected_sha256: str | None = None,
) -> str:
    """Verify `lock_path` matches `sha_path` and/or `expected_sha256` (fail-closed)."""
    actual = compute_lock_sha256(lock_path)
    if sha_path is not None:
        sp = Path(sha_path)
        if not sp.is_file():
            raise LockError(f"lock_sha256_file_missing:{sp}")
        lines = [ln.strip() for ln in sp.read_text(encoding="utf-8").splitlines() if ln.strip()]
        if len(lines) != 1:
            raise LockError(f"lock_sha256_malformed_line_count:{sp}:{len(lines)}")
        match = _SHA256_LINE_RE.fullmatch(lines[0])
        if not match:
            raise LockError(f"lock_sha256_malformed:{sp}:{lines[0]!r}")
        file_sha = match.group(1).lower()
        file_target = (match.group(2) or "").strip()
        if file_target and file_target != Path(lock_path).name:
            raise LockError(
                f"lock_sha256_target_mismatch:{sp}:expected={Path(lock_path).name}:got={file_target}"
            )
        if actual != file_sha:
            raise LockError(f"lock_sha256_mismatch:actual={actual}:expected={file_sha}")
    if expected_sha256 is not None:
        want = str(expected_sha256).strip().lower().removeprefix("sha256:")
        if not _HEX64_RE.fullmatch(want):
            raise LockError(f"invalid_expected_lock_sha256:{expected_sha256!r}")
        if actual != want:
            raise LockError(f"lock_sha256_mismatch:actual={actual}:expected={want}")
    return actual


def _is_image_from_id_call(node: ast.Call) -> bool:
    func = node.func
    if not isinstance(func, ast.Attribute) or func.attr != "from_id":
        return False
    val = func.value
    if isinstance(val, ast.Name) and val.id == "Image":
        return True
    if isinstance(val, ast.Attribute) and val.attr == "Image":
        return True
    return False


def _is_chained_on_image_from_id(node: ast.AST) -> bool:
    cur: ast.AST | None = node
    while isinstance(cur, ast.Call):
        if _is_image_from_id_call(cur):
            return True
        if isinstance(cur.func, ast.Attribute):
            cur = cur.func.value
        else:
            break
    return False


def _parse_env_call_dict(node: ast.Call, *, allow_splat: bool) -> dict[str, str]:
    dict_node: ast.AST | None = None
    if len(node.args) == 1 and not node.keywords:
        dict_node = node.args[0]
    elif not node.args and len(node.keywords) == 1 and node.keywords[0].arg == "vars":
        dict_node = node.keywords[0].value
    else:
        raise LockError("modal_app_env_invalid_signature")

    if not isinstance(dict_node, ast.Dict):
        raise LockError("modal_app_env_non_dict_literal")

    env_map: dict[str, str] = {}
    for key_node, val_node in zip(dict_node.keys, dict_node.values):
        if key_node is None:
            if not allow_splat:
                raise LockError("modal_app_env_splat_not_allowed")
            continue
        if not (isinstance(key_node, ast.Constant) and isinstance(key_node.value, str)):
            raise LockError("modal_app_env_non_literal_key")
        if not (isinstance(val_node, ast.Constant) and isinstance(val_node.value, str)):
            raise LockError(f"modal_app_env_non_literal_value:{key_node.value}")
        if key_node.value in env_map:
            raise LockError(f"modal_app_env_duplicate_key:{key_node.value}")
        env_map[key_node.value] = val_node.value
    return env_map


def _collect_whitelisted_non_ml_env_nodes(tree: ast.Module) -> dict[int, str]:
    """Map AST node id -> target image name for top-level whitelisted image `.env(...)` calls."""
    allowed_nodes: dict[int, str] = {}
    for stmt in tree.body:
        target_name: str | None = None
        expr: ast.AST | None = None
        if (
            isinstance(stmt, ast.Assign)
            and len(stmt.targets) == 1
            and isinstance(stmt.targets[0], ast.Name)
        ):
            target_name = stmt.targets[0].id
            expr = stmt.value
        elif (
            isinstance(stmt, ast.AnnAssign)
            and isinstance(stmt.target, ast.Name)
            and stmt.value is not None
        ):
            target_name = stmt.target.id
            expr = stmt.value
        if target_name in ALLOWED_NON_ML_IMAGE_ENV_VARS and expr is not None:
            cur: ast.AST | None = expr
            while isinstance(cur, ast.Call) and isinstance(cur.func, ast.Attribute):
                if cur.func.attr == "env":
                    allowed_nodes[id(cur)] = target_name
                cur = cur.func.value
    return allowed_nodes


def extract_modal_app_env(modal_app_source: str) -> dict[str, str]:
    """AST-extract and audit ALL `.env(...)` calls in `ml-service/modal_app.py` (fail-closed).

    Only two call sites are permitted in the entire module:
    1. `.env({...})` chained directly on `Image.from_id(...)` (`dependency_image`),
       which may include `**` dict splats (e.g. `**_RELEASE_PROVENANCE_ENV`).
    2. Top-level whitelisted non-ML images in `ALLOWED_NON_ML_IMAGE_ENV_VARS`
       (currently `tabpack_image` with exact `{'STOCKVISION_TABPACK_ROOT': '/opt/tabpack'}`
       and no `**` splat).

    Any other `.env(...)` call anywhere in the file (such as an extra `.env({...})`
    chained on `image = (dependency_image ...)`), any modified/extra key on a whitelisted
    image, or any non-literal/duplicate/missing/ambiguous env dict fails closed with `LockError`.
    """
    try:
        tree = ast.parse(modal_app_source)
    except SyntaxError as exc:
        raise LockError(f"modal_app_syntax_error:{exc}") from exc

    allowed_non_ml_nodes = _collect_whitelisted_non_ml_env_nodes(tree)
    seen_non_ml_owners: set[str] = set()
    found: list[dict[str, str]] = []
    for node in ast.walk(tree):
        if (
            not isinstance(node, ast.Call)
            or not isinstance(node.func, ast.Attribute)
            or node.func.attr != "env"
        ):
            continue

        if _is_chained_on_image_from_id(node.func.value):
            found.append(_parse_env_call_dict(node, allow_splat=True))
            continue

        owner = allowed_non_ml_nodes.get(id(node))
        if owner is not None:
            if owner in seen_non_ml_owners:
                raise LockError(
                    f"modal_app_duplicate_whitelisted_env_call:target={owner}:line={node.lineno}"
                )
            seen_non_ml_owners.add(owner)
            actual_env = _parse_env_call_dict(node, allow_splat=False)
            expected_env = ALLOWED_NON_ML_IMAGE_ENV_VARS[owner]
            if actual_env != expected_env:
                raise LockError(
                    f"modal_app_whitelisted_env_mismatch:target={owner}:"
                    f"actual={actual_env!r}:expected={expected_env!r}"
                )
            continue

        raise LockError(f"modal_app_unexpected_env_call:line={node.lineno}")

    if not found:
        raise LockError("modal_app_env_not_found")

    unique_items = {tuple(sorted(d.items())) for d in found}
    if len(unique_items) > 1:
        raise LockError(f"modal_app_env_ambiguous:{found!r}")

    result = found[0]
    if not result:
        raise LockError("modal_app_env_empty")
    return result


def extract_modal_app_image_from_id(modal_app_source: str) -> tuple[str, str]:
    """AST-extract `(image_id, canonical_from_id_expr)` from `ml-service/modal_app.py` (fail-closed)."""
    try:
        tree = ast.parse(modal_app_source)
    except SyntaxError as exc:
        raise LockError(f"modal_app_syntax_error:{exc}") from exc

    found: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not _is_image_from_id_call(node):
            continue
        arg_node: ast.AST | None = None
        if node.args:
            arg_node = node.args[0]
        else:
            for kw in node.keywords:
                if kw.arg == "image_id":
                    arg_node = kw.value
                    break
        if isinstance(arg_node, ast.Constant) and isinstance(arg_node.value, str) and arg_node.value.strip():
            found.append(arg_node.value.strip())
        else:
            raise LockError("modal_app_image_from_id_non_literal")

    unique = sorted(set(found))
    if not unique:
        raise LockError("modal_app_image_from_id_not_found")
    if len(unique) > 1:
        raise LockError(f"modal_app_image_from_id_ambiguous:{unique}")
    image_id = unique[0]
    return image_id, f'modal.Image.from_id("{image_id}")'


def generate_lock_artifacts(
    *,
    c0_lock_path: Path,
    c0_receipt_path: Path,
    modal_app_path: Path,
    out_lock_dir: Path = DEFAULT_LOCK_DIR,
    colab_probe_verification: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Generate `modal_lock.txt`, `lock.sha256`, and `lock_receipt.json` from C0 artifacts."""
    c0_lock = Path(c0_lock_path)
    c0_receipt = Path(c0_receipt_path)
    modal_app = Path(modal_app_path)
    out_dir = Path(out_lock_dir)

    if not c0_lock.is_file():
        raise LockError(f"c0_lock_missing:{c0_lock}")
    if not c0_receipt.is_file():
        raise LockError(f"c0_receipt_missing:{c0_receipt}")
    if not modal_app.is_file():
        raise LockError(f"modal_app_missing:{modal_app}")

    packages = parse_lock_file(c0_lock)
    c0_lock_sha = compute_lock_sha256(c0_lock)
    c0_receipt_sha = compute_lock_sha256(c0_receipt)

    c0_doc = json.loads(c0_receipt.read_text(encoding="utf-8"))
    if not isinstance(c0_doc, Mapping):
        raise LockError("c0_receipt_not_json_object")

    c0_image_id = str(c0_doc.get("image_id") or "").strip()
    if not c0_image_id:
        raise LockError("c0_receipt_image_id_missing")

    c0_declared_sha = str((c0_doc.get("lock_file") or {}).get("sha256") or "").strip().lower()
    if c0_declared_sha and c0_declared_sha != c0_lock_sha:
        raise LockError(
            f"c0_lock_sha_mismatch_with_receipt:actual={c0_lock_sha}:receipt={c0_declared_sha}"
        )

    modal_app_src = modal_app.read_text(encoding="utf-8")
    modal_image_id, modal_from_id_expr = extract_modal_app_image_from_id(modal_app_src)
    if modal_image_id != c0_image_id:
        raise LockError(
            f"modal_image_id_mismatch:modal_app={modal_image_id}:c0_receipt={c0_image_id}"
        )
    modal_env = extract_modal_app_env(modal_app_src)
    if modal_env != REQUIRED_MODAL_ENV_VARS:
        raise LockError(
            f"modal_env_vars_mismatch:modal_app={modal_env!r}:code={REQUIRED_MODAL_ENV_VARS!r}"
        )

    py_info = c0_doc.get("python") or {}
    py_ver = str(py_info.get("version") or DEFAULT_PYTHON_VERSION).strip()
    py_parts = py_ver.split(".")
    if len(py_parts) < 2:
        raise LockError(f"invalid_c0_python_version:{py_ver!r}")
    py_minor = f"{py_parts[0]}.{py_parts[1]}"

    torch_info = c0_doc.get("torch") or {}
    cudnn_info = c0_doc.get("cudnn") or {}
    nvidia_wheels = sorted(
        f"{name}=={ver}" for name, ver in packages.items() if name.startswith("nvidia-")
    )

    out_dir.mkdir(parents=True, exist_ok=True)
    dst_lock = out_dir / "modal_lock.txt"
    tmp_lock = out_dir / ".modal_lock.txt.tmp"
    shutil.copy2(c0_lock, tmp_lock)
    tmp_lock.replace(dst_lock)
    dst_sha = write_lock_sha256(dst_lock, out_dir / "lock.sha256")
    if dst_sha != c0_lock_sha:
        raise LockError(f"copied_lock_sha_mismatch:{dst_sha}!={c0_lock_sha}")

    receipt: dict[str, Any] = {
        "schema_version": "r33-colab-c1-lock-receipt-v1",
        "card": "#695 (#663-C1)",
        "image_id": modal_image_id,
        "image_from_id_string": modal_from_id_expr,
        "modal_app_source_path": "ml-service/modal_app.py",
        "lock_file": "modal_lock.txt",
        "lock_sha256_file": "lock.sha256",
        "lock_sha256": dst_sha,
        "package_count": len(packages),
        "python_version": py_ver,
        "python_minor": py_minor,
        "torch_version": str(torch_info.get("version") or ""),
        "torch_freeze_version": str(torch_info.get("freeze_version") or packages.get("torch", "")),
        "torch_cuda": str(torch_info.get("cuda") or ""),
        "cudnn_version": str(cudnn_info.get("version") or ""),
        "cudnn_int": int(cudnn_info.get("torch_backends_cudnn_version") or 0),
        "nvidia_wheels": nvidia_wheels,
        "required_env_vars": dict(REQUIRED_MODAL_ENV_VARS),
        "required_gpu_name": REQUIRED_GPU_NAME,
        "non_runtime_package_whitelist": sorted(NON_RUNTIME_PACKAGE_WHITELIST),
        "source_c0_card": str(c0_doc.get("card") or "#694 (#663-C0)"),
        "source_c0_receipt_sha256": c0_receipt_sha,
        "c0_drift_alignment_policy": (
            "Wei 2026-12-18 AQ: C1 aligns strictly to Modal image actual versions "
            "(aiohttp==3.13.5, Mako==1.3.11); requirements.txt pin drift tracked in #774."
        ),
    }
    if colab_probe_verification is not None:
        receipt["colab_probe_verification"] = dict(colab_probe_verification)

    dst_receipt = out_dir / "lock_receipt.json"
    tmp_receipt = out_dir / ".lock_receipt.json.tmp"
    tmp_receipt.write_text(
        json.dumps(receipt, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    tmp_receipt.replace(dst_receipt)
    return receipt


def verify_lock_receipt_against_modal_app(
    lock_dir: Path = DEFAULT_LOCK_DIR,
    modal_app_path: Path | None = None,
) -> dict[str, Any]:
    """Fail-closed check of `modal_lock.txt`, `lock.sha256`, `lock_receipt.json`, and `modal_app.py`."""
    ldir = Path(lock_dir)
    lock_path = ldir / "modal_lock.txt"
    sha_path = ldir / "lock.sha256"
    receipt_path = ldir / "lock_receipt.json"

    if not receipt_path.is_file():
        raise LockError(f"lock_receipt_missing:{receipt_path}")
    try:
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise LockError(f"lock_receipt_unreadable:{receipt_path}:{exc}") from exc
    if not isinstance(receipt, dict):
        raise LockError("lock_receipt_not_json_object")

    packages = parse_lock_file(lock_path)
    actual_sha = verify_lock_sha256(
        lock_path,
        sha_path,
        expected_sha256=str(receipt.get("lock_sha256") or ""),
    )
    if int(receipt.get("package_count") or -1) != len(packages):
        raise LockError(
            f"lock_receipt_package_count_mismatch:actual={len(packages)}:receipt={receipt.get('package_count')}"
        )

    receipt_image_id = str(receipt.get("image_id") or "").strip()
    if not receipt_image_id:
        raise LockError("lock_receipt_image_id_missing")
    expected_from_id = f'modal.Image.from_id("{receipt_image_id}")'
    if str(receipt.get("image_from_id_string") or "").strip() != expected_from_id:
        raise LockError(
            f"lock_receipt_image_from_id_string_mismatch:{receipt.get('image_from_id_string')!r}"
        )

    receipt_env = receipt.get("required_env_vars")
    if not isinstance(receipt_env, dict) or receipt_env != REQUIRED_MODAL_ENV_VARS:
        raise LockError(
            f"lock_receipt_env_vars_mismatch:receipt={receipt_env!r}:code={REQUIRED_MODAL_ENV_VARS!r}"
        )

    if modal_app_path is not None:
        mpath = Path(modal_app_path)
        if not mpath.is_file():
            raise LockError(f"modal_app_missing:{mpath}")
        modal_app_src = mpath.read_text(encoding="utf-8")
        modal_image_id, modal_expr = extract_modal_app_image_from_id(modal_app_src)
        if modal_image_id != receipt_image_id:
            raise LockError(
                f"modal_image_id_mismatch:modal_app={modal_image_id}:lock_receipt={receipt_image_id}"
            )
        if modal_expr != expected_from_id:
            raise LockError(
                f"modal_from_id_expr_mismatch:modal_app={modal_expr}:lock_receipt={expected_from_id}"
            )
        modal_env = extract_modal_app_env(modal_app_src)
        if modal_env != REQUIRED_MODAL_ENV_VARS:
            raise LockError(
                f"modal_env_vars_mismatch:modal_app={modal_env!r}:code={REQUIRED_MODAL_ENV_VARS!r}"
            )
        if modal_env != receipt_env:
            raise LockError(
                f"modal_env_vars_mismatch:modal_app={modal_env!r}:lock_receipt={receipt_env!r}"
            )

    return {
        "ok": True,
        "image_id": receipt_image_id,
        "image_from_id_string": expected_from_id,
        "lock_sha256": actual_sha,
        "package_count": len(packages),
        "required_env_vars": dict(REQUIRED_MODAL_ENV_VARS),
    }


def _run_cmd(
    cmd: Sequence[str],
    *,
    env: Mapping[str, str] | None = None,
    stage: str,
) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        list(cmd),
        capture_output=True,
        text=True,
        env=dict(env) if env is not None else None,
    )
    if proc.returncode != 0:
        tail = ((proc.stderr or "") + "\n" + (proc.stdout or "")).strip()[-1200:]
        raise LockError(f"venv_build_step_failed:{stage}:rc={proc.returncode}:{tail}")
    return proc


def _resolve_uv_binary(uv_bin: str | None = None) -> str:
    if uv_bin:
        p = Path(uv_bin)
        if p.is_file() and os.access(p, os.X_OK):
            return str(p)
        resolved = shutil.which(uv_bin)
        if resolved:
            return resolved
        raise LockError(f"uv_binary_not_found:{uv_bin}")
    for candidate in (
        shutil.which("uv"),
        str(Path.home() / ".local" / "bin" / "uv"),
        "/usr/local/bin/uv",
    ):
        if candidate and Path(candidate).is_file() and os.access(candidate, os.X_OK):
            return candidate
    raise LockError("uv_binary_not_found:install uv before calling build_colab_venv")


def _partition_lock_packages(packages: Mapping[str, str]) -> tuple[list[str], list[str], list[str]]:
    """Split pinned packages into (bootstrap_pins, no_build_iso_pins, remaining_pins)."""
    bootstrap_set = {canonicalize_pkg_name(p) for p in BOOTSTRAP_BUILD_PACKAGES}
    no_iso_set = {canonicalize_pkg_name(p) for p in NO_BUILD_ISOLATION_PACKAGES}
    bootstrap: list[str] = []
    for name in BOOTSTRAP_BUILD_PACKAGES:
        cname = canonicalize_pkg_name(name)
        if cname in packages:
            bootstrap.append(f"{cname}=={packages[cname]}")
    no_iso: list[str] = []
    for name in NO_BUILD_ISOLATION_PACKAGES:
        cname = canonicalize_pkg_name(name)
        if cname in packages:
            no_iso.append(f"{cname}=={packages[cname]}")
    remaining = [
        f"{name}=={ver}"
        for name, ver in sorted(packages.items())
        if name not in bootstrap_set and name not in no_iso_set
    ]
    return bootstrap, no_iso, remaining


def write_modal_env_script(venv_dir: Path) -> Path:
    """Write `<venv_dir>/r33_modal_env.sh` exporting exact `modal_app.py:139-143` env vars."""
    out = Path(venv_dir) / "r33_modal_env.sh"
    lines = ["#!/usr/bin/env bash", "# Exported from ml-service/modal_app.py:139-143"]
    for key, val in REQUIRED_MODAL_ENV_VARS.items():
        lines.append(f'export {key}="{val}"')
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return out


def build_colab_venv(
    *,
    venv_dir: Path,
    lock_path: Path,
    python_version: str = DEFAULT_PYTHON_VERSION,
    uv_bin: str | None = None,
    lock_sha256_path: Path | None = None,
    expected_lock_sha256: str | None = None,
    extra_index_url: str | None = None,
) -> dict[str, Any]:
    """Create a fresh pinned `uv` venv on Colab L4 matching `modal_lock.txt` line-for-line."""
    vdir = Path(venv_dir).resolve()
    lpath = Path(lock_path).resolve()
    packages = parse_lock_file(lpath)
    lock_sha = verify_lock_sha256(
        lpath,
        lock_sha256_path,
        expected_sha256=expected_lock_sha256,
    )
    uv = _resolve_uv_binary(uv_bin)

    install_env = dict(os.environ)
    install_env.update(REQUIRED_MODAL_ENV_VARS)
    install_env["UV_PYTHON_DOWNLOADS"] = "automatic"
    # Force Cython to regenerate `.c`/`.cpp` from `.pyx` when building sdists (notably
    # `scikit-learn-extra==0.3.0`, whose tarball ships `_commonnn_inner.cpp` 8s newer than
    # `.pyx`; newer `uv` preserves tar mtimes and would otherwise skip regeneration, failing
    # on Python 3.12 `ob_digit` changes).
    install_env["CYTHON_FORCE_REGEN"] = "1"

    _run_cmd(
        [uv, "venv", "--python", python_version, "--seed", "--clear", str(vdir)],
        env=install_env,
        stage="uv_venv",
    )

    venv_python = vdir / "bin" / "python"
    if not venv_python.is_file():
        raise LockError(f"venv_python_missing_after_create:{venv_python}")

    bootstrap, no_iso, remaining = _partition_lock_packages(packages)
    index_args: list[str] = []
    if extra_index_url:
        index_args = ["--extra-index-url", extra_index_url]

    with tempfile.TemporaryDirectory(prefix="r33_c1_lock_") as tmp_s:
        tmp_dir = Path(tmp_s)
        if bootstrap:
            boot_req = tmp_dir / "bootstrap.txt"
            boot_req.write_text("\n".join(bootstrap) + "\n", encoding="utf-8")
            _run_cmd(
                [
                    uv,
                    "pip",
                    "install",
                    "--python",
                    str(venv_python),
                    "--no-deps",
                    *index_args,
                    "-r",
                    str(boot_req),
                ],
                env=install_env,
                stage="uv_pip_bootstrap",
            )
        if no_iso:
            no_iso_req = tmp_dir / "no_build_iso.txt"
            no_iso_req.write_text("\n".join(no_iso) + "\n", encoding="utf-8")
            _run_cmd(
                [
                    uv,
                    "pip",
                    "install",
                    "--python",
                    str(venv_python),
                    "--no-build-isolation",
                    "--no-deps",
                    *index_args,
                    "-r",
                    str(no_iso_req),
                ],
                env=install_env,
                stage="uv_pip_no_build_isolation",
            )
        if remaining:
            rem_req = tmp_dir / "remaining.txt"
            rem_req.write_text("\n".join(remaining) + "\n", encoding="utf-8")
            _run_cmd(
                [
                    uv,
                    "pip",
                    "install",
                    "--python",
                    str(venv_python),
                    "--no-deps",
                    *index_args,
                    "-r",
                    str(rem_req),
                ],
                env=install_env,
                stage="uv_pip_remaining",
            )

    env_script = write_modal_env_script(vdir)
    return {
        "ok": True,
        "venv_dir": str(vdir),
        "venv_python": str(venv_python),
        "python_version": python_version,
        "lock_path": str(lpath),
        "lock_sha256": lock_sha,
        "package_count": len(packages),
        "env_script": str(env_script),
        "required_env_vars": dict(REQUIRED_MODAL_ENV_VARS),
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="#663-C1 Modal lock & Colab pinned venv CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    p_gen = sub.add_parser("generate", help="Generate lock/ artifacts from C0 output")
    p_gen.add_argument("--c0-lock", type=Path, required=True)
    p_gen.add_argument("--c0-receipt", type=Path, required=True)
    p_gen.add_argument("--modal-app", type=Path, required=True)
    p_gen.add_argument("--out-dir", type=Path, default=DEFAULT_LOCK_DIR)

    p_ver = sub.add_parser("verify", help="Verify lock/ artifacts against lock.sha256 & modal_app.py")
    p_ver.add_argument("--lock-dir", type=Path, default=DEFAULT_LOCK_DIR)
    p_ver.add_argument("--modal-app", type=Path, default=None)

    p_bld = sub.add_parser("build", help="Build pinned uv venv on Colab L4 matching modal_lock.txt")
    p_bld.add_argument("--venv", type=Path, required=True)
    p_bld.add_argument("--lock", type=Path, default=DEFAULT_LOCK_FILE)
    p_bld.add_argument("--lock-sha256", type=Path, default=None)
    p_bld.add_argument("--expected-sha256", type=str, default=None)
    p_bld.add_argument("--python", type=str, default=DEFAULT_PYTHON_VERSION)
    p_bld.add_argument("--uv-bin", type=str, default=None)
    p_bld.add_argument("--extra-index-url", type=str, default=None)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        if args.command == "generate":
            res = generate_lock_artifacts(
                c0_lock_path=args.c0_lock,
                c0_receipt_path=args.c0_receipt,
                modal_app_path=args.modal_app,
                out_lock_dir=args.out_dir,
            )
        elif args.command == "verify":
            res = verify_lock_receipt_against_modal_app(
                lock_dir=args.lock_dir,
                modal_app_path=args.modal_app,
            )
        elif args.command == "build":
            res = build_colab_venv(
                venv_dir=args.venv,
                lock_path=args.lock,
                python_version=args.python,
                uv_bin=args.uv_bin,
                lock_sha256_path=args.lock_sha256,
                expected_lock_sha256=args.expected_sha256,
                extra_index_url=args.extra_index_url,
            )
        else:  # pragma: no cover
            raise LockError(f"unknown_command:{args.command}")
    except LockError as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2
    print(json.dumps(res, indent=2, sort_keys=True, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
