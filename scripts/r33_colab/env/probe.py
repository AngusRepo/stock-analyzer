"""#663-C1: Runtime environment probe & fail-closed line-by-line lock verifier.

Compatible with C3 runner (`runner.py:454-456`):
    `<venv>/bin/python -m scripts.r33_colab.env.probe --lock <remote_root>/work/modal_lock.txt`

Outputs full probe JSON (python, pip freeze, torch/cuda/cudnn, GPU name/VRAM,
vCPU, RAM, NVIDIA driver, env vars, lock sha256) and compares line-by-line against
`modal_lock.txt`. Only hardcoded `NON_RUNTIME_PACKAGE_WHITELIST` entries may differ.
Exits non-zero (rc=2) and prints structured diffs on any lock/GPU/Python/env mismatch.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
from typing import Any, Mapping, Sequence

from scripts.r33_colab.env.build_lock import (
    DEFAULT_LOCK_FILE,
    DEFAULT_PYTHON_VERSION,
    NON_RUNTIME_PACKAGE_WHITELIST,
    REQUIRED_GPU_NAME,
    REQUIRED_MODAL_ENV_VARS,
    LockError,
    canonicalize_pkg_name,
    compute_lock_sha256,
    extract_modal_app_env,
    extract_modal_app_image_from_id,
    parse_lock_file,
    parse_lock_text,
    verify_lock_sha256,
)

EXPECTED_PYTHON_MINOR = ".".join(DEFAULT_PYTHON_VERSION.split(".")[:2])
EXPECTED_TORCH_CUDA = "13.0"
EXPECTED_CUDNN_INT = 92400


@dataclass(frozen=True)
class ProbeResult:
    ok: bool
    errors: tuple[str, ...]
    report: dict[str, Any]


def _collect_pip_freeze(python_exe: str | None = None) -> list[str]:
    """Run `python -m pip freeze --all` and return sorted `name==version` lines."""
    exe = python_exe or sys.executable
    proc = subprocess.run(
        [exe, "-m", "pip", "freeze", "--all"],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "").strip()[-500:]
        raise LockError(f"pip_freeze_failed:rc={proc.returncode}:{detail}")
    lines = [ln.strip() for ln in proc.stdout.splitlines() if ln.strip() and not ln.strip().startswith("#")]
    return sorted(lines, key=lambda s: s.lower())


def _collect_nvidia_smi() -> dict[str, Any]:
    """Query GPU name, VRAM (MiB), count, driver version, and UUID via `nvidia-smi`."""
    smi = shutil.which("nvidia-smi")
    if not smi:
        return {
            "available": False,
            "name": None,
            "vram_mb": None,
            "count": 0,
            "driver_version": None,
            "uuid": None,
        }
    proc = subprocess.run(
        [
            smi,
            "--query-gpu=name,memory.total,driver_version,uuid",
            "--format=csv,noheader,nounits",
        ],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0 or not proc.stdout.strip():
        return {
            "available": False,
            "name": None,
            "vram_mb": None,
            "count": 0,
            "driver_version": None,
            "uuid": None,
        }
    rows = [r.strip() for r in proc.stdout.splitlines() if r.strip()]
    first_parts = [p.strip() for p in rows[0].split(",")]
    name = first_parts[0] if len(first_parts) >= 1 else None
    vram_mb: int | None = None
    if len(first_parts) >= 2:
        try:
            vram_mb = int(float(first_parts[1]))
        except ValueError:
            vram_mb = None
    driver = first_parts[2] if len(first_parts) >= 3 and first_parts[2] else None
    gpu_uuid = first_parts[3] if len(first_parts) >= 4 and first_parts[3] else None
    return {
        "available": True,
        "name": name,
        "vram_mb": vram_mb,
        "count": len(rows),
        "driver_version": driver,
        "uuid": gpu_uuid,
    }


def _collect_torch_and_cudnn() -> tuple[dict[str, Any], dict[str, Any]]:
    """Inspect installed `torch`, `torch.version.cuda`, and `torch.backends.cudnn.version()`."""
    try:
        import torch  # type: ignore[import-not-found]
    except Exception as exc:
        return (
            {
                "available": False,
                "version": None,
                "cuda": None,
                "cuda_available": False,
                "device_count": 0,
                "device_name": None,
                "import_error": str(exc),
            },
            {"version_int": None, "version": None},
        )
    cuda_ok = bool(torch.cuda.is_available())
    dev_count = int(torch.cuda.device_count()) if cuda_ok else 0
    dev_name = str(torch.cuda.get_device_name(0)) if dev_count > 0 else None
    cudnn_raw = torch.backends.cudnn.version()
    cudnn_int = int(cudnn_raw) if cudnn_raw is not None else None
    cudnn_str: str | None = None
    if cudnn_int is not None:
        major = cudnn_int // 10000
        minor = (cudnn_int % 10000) // 100
        patch = cudnn_int % 100
        cudnn_str = f"{major}.{minor}.{patch}"
    return (
        {
            "available": True,
            "version": str(torch.__version__),
            "cuda": str(torch.version.cuda) if torch.version.cuda is not None else None,
            "cuda_available": cuda_ok,
            "device_count": dev_count,
            "device_name": dev_name,
        },
        {"version_int": cudnn_int, "version": cudnn_str},
    )


def _collect_ram_mb() -> int | None:
    """Read total host RAM in MiB using Linux `/proc/meminfo` or POSIX `sysconf`."""
    meminfo = Path("/proc/meminfo")
    if meminfo.is_file():
        try:
            for line in meminfo.read_text(encoding="utf-8").splitlines():
                if line.startswith("MemTotal:"):
                    parts = line.split()
                    if len(parts) >= 2:
                        return int(parts[1]) // 1024
        except OSError:
            pass
    try:
        pages = os.sysconf("SC_PHYS_PAGES")
        page_size = os.sysconf("SC_PAGE_SIZE")
        if isinstance(pages, int) and isinstance(page_size, int) and pages > 0 and page_size > 0:
            return (pages * page_size) // (1024 * 1024)
    except (AttributeError, ValueError, OSError):
        pass
    return None


def _collect_boot_id() -> str | None:
    """Read Linux `/proc/sys/kernel/random/boot_id` (`None` on non-Linux hosts)."""
    boot_id_path = Path("/proc/sys/kernel/random/boot_id")
    if boot_id_path.is_file():
        try:
            val = boot_id_path.read_text(encoding="utf-8").strip()
            return val or None
        except OSError:
            return None
    return None


def collect_env_probe(
    *,
    session_name: str | None = None,
    python_exe: str | None = None,
) -> dict[str, Any]:
    """Collect full runtime environment probe dictionary on the active interpreter."""
    torch_info, cudnn_info = _collect_torch_and_cudnn()
    gpu_info = _collect_nvidia_smi()
    if gpu_info.get("name") is None and torch_info.get("device_name"):
        gpu_info["name"] = torch_info["device_name"]
    freeze_lines = _collect_pip_freeze(python_exe=python_exe)
    env_snapshot = {k: os.environ.get(k) for k in REQUIRED_MODAL_ENV_VARS}
    return {
        "schema_version": "r33-colab-c1-env-probe-v1",
        "probed_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "session_name": session_name or os.environ.get("R33_COLAB_SESSION_NAME") or None,
        "python": {
            "version": platform.python_version(),
            "major_minor": f"{sys.version_info.major}.{sys.version_info.minor}",
            "full": sys.version.replace("\n", " "),
            "executable": str(Path(python_exe or sys.executable).resolve()),
        },
        "torch": torch_info,
        "cudnn": cudnn_info,
        "gpu": gpu_info,
        "host": {
            "vcpu": os.cpu_count(),
            "ram_mb": _collect_ram_mb(),
            "platform": platform.platform(),
            "machine": platform.machine(),
            "boot_id": _collect_boot_id(),
        },
        "env_vars": env_snapshot,
        "pip_freeze": freeze_lines,
        "pip_freeze_count": len(freeze_lines),
    }


def compare_freeze_against_lock(
    actual_freeze_lines: Sequence[str],
    lock_packages: Mapping[str, str],
    *,
    whitelist: frozenset[str] = NON_RUNTIME_PACKAGE_WHITELIST,
) -> dict[str, Any]:
    """Compare `pip freeze --all` line-by-line against `modal_lock.txt`.

    Only packages whose PEP 503 canonical name is in `whitelist` (hardcoded
    `NON_RUNTIME_PACKAGE_WHITELIST`) may differ without failing the gate.
    """
    canon_whitelist = frozenset(canonicalize_pkg_name(p) for p in whitelist)
    actual_map = parse_lock_text("\n".join(actual_freeze_lines), source="<pip_freeze>")
    lock_map = {canonicalize_pkg_name(k): str(v) for k, v in lock_packages.items()}

    missing: list[dict[str, str]] = []
    extra: list[dict[str, str]] = []
    version_mismatch: list[dict[str, str]] = []
    whitelisted_diffs: list[dict[str, Any]] = []

    all_names = sorted(set(lock_map.keys()) | set(actual_map.keys()))
    for name in all_names:
        in_lock = name in lock_map
        in_actual = name in actual_map
        if in_lock and not in_actual:
            entry = {"package": name, "kind": "missing", "expected": lock_map[name], "actual": None}
            if name in canon_whitelist:
                whitelisted_diffs.append(entry)
            else:
                missing.append({"package": name, "expected": lock_map[name]})
        elif in_actual and not in_lock:
            entry = {"package": name, "kind": "extra", "expected": None, "actual": actual_map[name]}
            if name in canon_whitelist:
                whitelisted_diffs.append(entry)
            else:
                extra.append({"package": name, "actual": actual_map[name]})
        else:
            if actual_map[name] != lock_map[name]:
                entry = {
                    "package": name,
                    "kind": "version_mismatch",
                    "expected": lock_map[name],
                    "actual": actual_map[name],
                }
                if name in canon_whitelist:
                    whitelisted_diffs.append(entry)
                else:
                    version_mismatch.append(
                        {"package": name, "expected": lock_map[name], "actual": actual_map[name]}
                    )

    ok = not (missing or extra or version_mismatch)
    return {
        "ok": ok,
        "lock_package_count": len(lock_map),
        "actual_package_count": len(actual_map),
        "missing": missing,
        "extra": extra,
        "version_mismatch": version_mismatch,
        "whitelisted_diffs": whitelisted_diffs,
        "whitelist": sorted(canon_whitelist),
    }


GPU_NAME_PATTERNS: Mapping[str, re.Pattern[str]] = {
    "L4": re.compile(r"^NVIDIA L4$"),
    # Standard Colab A100 shape reports e.g. "NVIDIA A100-SXM4-40GB".
    "A100": re.compile(r"^NVIDIA A100(?:-[A-Z0-9]+)*$"),
}


def run_probe_and_validate(
    *,
    lock_path: Path,
    probe_data: Mapping[str, Any] | None = None,
    lock_receipt_path: Path | None = None,
    lock_sha256_path: Path | None = None,
    modal_app_path: Path | None = None,
    require_gpu: bool = True,
    require_env_vars: bool = False,
    session_name: str | None = None,
    gpu_type: str | None = None,
) -> ProbeResult:
    """Collect (or accept) env probe and validate line-by-line against `modal_lock.txt`."""
    if gpu_type is not None and gpu_type not in GPU_NAME_PATTERNS:
        raise LockError(f"probe_gpu_type_invalid:{gpu_type!r}")
    lpath = Path(lock_path)
    lock_packages = parse_lock_file(lpath)
    lock_sha = verify_lock_sha256(lpath, lock_sha256_path)

    receipt: dict[str, Any] | None = None
    if lock_receipt_path is not None:
        rpath = Path(lock_receipt_path)
        if not rpath.is_file():
            raise LockError(f"lock_receipt_missing:{rpath}")
        receipt = json.loads(rpath.read_text(encoding="utf-8"))
        if not isinstance(receipt, dict):
            raise LockError("lock_receipt_not_json_object")

    probe = dict(probe_data) if probe_data is not None else collect_env_probe(session_name=session_name)
    errors: list[str] = []

    # 1. Receipt & Modal Image.from_id consistency (fail-closed)
    expected_py_minor = EXPECTED_PYTHON_MINOR
    expected_torch_ver: str | None = None
    expected_torch_cuda = EXPECTED_TORCH_CUDA
    expected_cudnn_int: int | None = EXPECTED_CUDNN_INT
    expected_gpu_name = REQUIRED_GPU_NAME

    if receipt is not None:
        receipt_sha = str(receipt.get("lock_sha256") or "").strip().lower()
        if receipt_sha != lock_sha:
            errors.append(f"lock_receipt_sha_mismatch:actual={lock_sha}:receipt={receipt_sha}")
        if receipt.get("python_minor"):
            expected_py_minor = str(receipt["python_minor"]).strip()
        if receipt.get("torch_version"):
            expected_torch_ver = str(receipt["torch_version"]).strip()
        if receipt.get("torch_cuda"):
            expected_torch_cuda = str(receipt["torch_cuda"]).strip()
        if receipt.get("cudnn_int"):
            expected_cudnn_int = int(receipt["cudnn_int"])
        if receipt.get("required_gpu_name"):
            expected_gpu_name = str(receipt["required_gpu_name"]).strip()

    if modal_app_path is not None:
        mpath = Path(modal_app_path)
        if not mpath.is_file():
            errors.append(f"modal_app_missing:{mpath}")
        else:
            modal_app_src = mpath.read_text(encoding="utf-8")
            if receipt is not None:
                try:
                    modal_id, _ = extract_modal_app_image_from_id(modal_app_src)
                except LockError as exc:
                    errors.append(f"modal_image_id_error:{exc}")
                else:
                    receipt_id = str(receipt.get("image_id") or "").strip()
                    if modal_id != receipt_id:
                        errors.append(
                            f"modal_image_id_mismatch:modal_app={modal_id}:lock_receipt={receipt_id}"
                        )
            try:
                modal_env = extract_modal_app_env(modal_app_src)
            except LockError as exc:
                errors.append(f"modal_env_vars_mismatch:{exc}")
            else:
                if modal_env != REQUIRED_MODAL_ENV_VARS:
                    errors.append(
                        f"modal_env_vars_mismatch:modal_app={modal_env!r}:code={REQUIRED_MODAL_ENV_VARS!r}"
                    )
                if receipt is not None:
                    receipt_env = receipt.get("required_env_vars")
                    if not isinstance(receipt_env, dict) or modal_env != receipt_env:
                        errors.append(
                            f"modal_env_vars_mismatch:modal_app={modal_env!r}:lock_receipt={receipt_env!r}"
                        )
    elif receipt is not None:
        receipt_env = receipt.get("required_env_vars")
        if not isinstance(receipt_env, dict) or receipt_env != REQUIRED_MODAL_ENV_VARS:
            errors.append(
                f"lock_receipt_env_vars_mismatch:receipt={receipt_env!r}:code={REQUIRED_MODAL_ENV_VARS!r}"
            )

    # 2. Python minor version match (never Colab Py 3.13)
    py_info = probe.get("python") or {}
    actual_py_minor = str(py_info.get("major_minor") or "").strip()
    if actual_py_minor != expected_py_minor:
        errors.append(
            f"python_minor_mismatch:actual={actual_py_minor}:expected={expected_py_minor}"
        )

    # 3. Line-by-line pip freeze vs modal_lock.txt (only NON_RUNTIME_PACKAGE_WHITELIST allowed)
    freeze_lines = list(probe.get("pip_freeze") or [])
    try:
        diff = compare_freeze_against_lock(
            freeze_lines,
            lock_packages,
            whitelist=NON_RUNTIME_PACKAGE_WHITELIST,
        )
    except LockError as exc:
        diff = {"ok": False, "parse_error": str(exc)}
        errors.append(f"pip_freeze_parse_error:{exc}")
    else:
        if not diff["ok"]:
            errors.append(
                "package_lock_mismatch:"
                f"missing={len(diff['missing'])}:"
                f"extra={len(diff['extra'])}:"
                f"version_mismatch={len(diff['version_mismatch'])}"
            )

    # 4. Torch / CUDA / cuDNN parity checks
    torch_info = probe.get("torch") or {}
    cudnn_info = probe.get("cudnn") or {}
    if not torch_info.get("available"):
        errors.append("torch_not_importable")
    else:
        actual_torch_ver = str(torch_info.get("version") or "").strip()
        if expected_torch_ver and actual_torch_ver != expected_torch_ver:
            errors.append(
                f"torch_version_mismatch:actual={actual_torch_ver}:expected={expected_torch_ver}"
            )
        actual_cuda = str(torch_info.get("cuda") or "").strip()
        if expected_torch_cuda and actual_cuda != expected_torch_cuda:
            errors.append(
                f"torch_cuda_mismatch:actual={actual_cuda}:expected={expected_torch_cuda}"
            )
        actual_cudnn_int = cudnn_info.get("version_int")
        if expected_cudnn_int and actual_cudnn_int != expected_cudnn_int:
            errors.append(
                f"cudnn_version_mismatch:actual={actual_cudnn_int}:expected={expected_cudnn_int}"
            )

    # 5. GPU == NVIDIA L4 (fail-closed when require_gpu=True)
    gpu_info = probe.get("gpu") or {}
    if require_gpu:
        gpu_name = str(gpu_info.get("name") or "").strip()
        if gpu_type is not None:
            # Explicit request (Card #996) wins over the L4-era `required_gpu_name` receipt field.
            if GPU_NAME_PATTERNS[gpu_type].match(gpu_name) is None:
                errors.append(f"gpu_name_mismatch:actual={gpu_name!r}:expected_gpu_type={gpu_type!r}")
        elif gpu_name != expected_gpu_name:
            errors.append(f"gpu_name_mismatch:actual={gpu_name!r}:expected={expected_gpu_name!r}")
        if not torch_info.get("cuda_available"):
            errors.append("torch_cuda_not_available")

    # 6. Modal env vars (fail-closed on any wrong value; also fail on missing when require_env_vars=True)
    env_vars = probe.get("env_vars") or {}
    for key, want_val in REQUIRED_MODAL_ENV_VARS.items():
        actual_val = env_vars.get(key)
        if actual_val is None:
            if require_env_vars:
                errors.append(f"env_var_missing:{key}:expected={want_val!r}")
        elif str(actual_val) != want_val:
            errors.append(f"env_var_mismatch:{key}:actual={actual_val!r}:expected={want_val!r}")

    ok = len(errors) == 0
    report: dict[str, Any] = {
        "ok": ok,
        "errors": list(errors),
        "lock": {
            "path": str(lpath),
            "sha256": lock_sha,
            "package_count": len(lock_packages),
            "image_id": receipt.get("image_id") if receipt else None,
        },
        "probe": probe,
        "lock_diff": diff,
    }
    return ProbeResult(ok=ok, errors=tuple(errors), report=report)


def compare_two_session_probes(
    report_a: Mapping[str, Any],
    report_b: Mapping[str, Any],
    *,
    require_vm_identity: bool = True,
) -> dict[str, Any]:
    """Verify #695 acceptance criterion: two independent Colab sessions both match lock & each other.

    `require_vm_identity=True` (default, fail-closed) requires both probe reports to carry
    non-empty, distinct `gpu.uuid` and `host.boot_id` so two sessions self-prove distinct VMs.
    Pass `require_vm_identity=False` ONLY when validating archived r1 legacy historical receipts
    captured before `gpu.uuid`/`host.boot_id` telemetry existed.
    """
    errors: list[str] = []
    for label, rep in (("session_1", report_a), ("session_2", report_b)):
        if rep.get("ok") is not True:
            errors.append(f"{label}_probe_not_ok:{rep.get('errors')}")
        ldiff = rep.get("lock_diff") or {}
        if ldiff.get("ok") is not True:
            errors.append(f"{label}_lock_diff_not_ok")
        gpu_name = ((rep.get("probe") or {}).get("gpu") or {}).get("name")
        if gpu_name != REQUIRED_GPU_NAME:
            errors.append(f"{label}_gpu_not_l4:{gpu_name!r}")

    pa = report_a.get("probe") or {}
    pb = report_b.get("probe") or {}

    sa = str(pa.get("session_name") or "").strip()
    sb = str(pb.get("session_name") or "").strip()
    if not sa or not sb:
        errors.append(f"session_name_missing:s1={sa!r}:s2={sb!r}")
    elif sa == sb:
        errors.append(f"sessions_not_independent:same_session_name={sa!r}")

    gpu_uuid_a = str((pa.get("gpu") or {}).get("uuid") or "").strip() or None
    gpu_uuid_b = str((pb.get("gpu") or {}).get("uuid") or "").strip() or None
    if not gpu_uuid_a or not gpu_uuid_b:
        if require_vm_identity:
            errors.append(f"missing_gpu_uuid:s1={gpu_uuid_a!r}:s2={gpu_uuid_b!r}")
    elif gpu_uuid_a == gpu_uuid_b:
        errors.append(f"sessions_not_independent:same_gpu_uuid={gpu_uuid_a!r}")

    boot_id_a = str((pa.get("host") or {}).get("boot_id") or "").strip() or None
    boot_id_b = str((pb.get("host") or {}).get("boot_id") or "").strip() or None
    if not boot_id_a or not boot_id_b:
        if require_vm_identity:
            errors.append(f"missing_boot_id:s1={boot_id_a!r}:s2={boot_id_b!r}")
    elif boot_id_a == boot_id_b:
        errors.append(f"sessions_not_independent:same_boot_id={boot_id_a!r}")

    la_sha = (report_a.get("lock") or {}).get("sha256")
    lb_sha = (report_b.get("lock") or {}).get("sha256")
    if not la_sha or la_sha != lb_sha:
        errors.append(f"lock_sha_mismatch_between_sessions:{la_sha}!={lb_sha}")

    for field, getter in (
        ("python_version", lambda p: (p.get("python") or {}).get("version")),
        ("torch_version", lambda p: (p.get("torch") or {}).get("version")),
        ("torch_cuda", lambda p: (p.get("torch") or {}).get("cuda")),
        ("cudnn_int", lambda p: (p.get("cudnn") or {}).get("version_int")),
        ("gpu_name", lambda p: (p.get("gpu") or {}).get("name")),
        ("pip_freeze", lambda p: p.get("pip_freeze")),
    ):
        va, vb = getter(pa), getter(pb)
        if va != vb:
            errors.append(f"cross_session_mismatch:{field}")

    return {
        "ok": len(errors) == 0,
        "errors": errors,
        "session_1": sa,
        "session_2": sb,
        "lock_sha256": la_sha,
        "python_version": (pa.get("python") or {}).get("version"),
        "torch_version": (pa.get("torch") or {}).get("version"),
        "torch_cuda": (pa.get("torch") or {}).get("cuda"),
        "cudnn_int": (pa.get("cudnn") or {}).get("version_int"),
        "gpu_name": (pa.get("gpu") or {}).get("name"),
        "package_count": (report_a.get("lock") or {}).get("package_count"),
        "session_1_whitelisted_diffs": len(((report_a.get("lock_diff") or {}).get("whitelisted_diffs") or [])),
        "session_2_whitelisted_diffs": len(((report_b.get("lock_diff") or {}).get("whitelisted_diffs") or [])),
        "gpu_uuid_distinct": (gpu_uuid_a != gpu_uuid_b) if (gpu_uuid_a and gpu_uuid_b) else None,
        "boot_id_distinct": (boot_id_a != boot_id_b) if (boot_id_a and boot_id_b) else None,
    }


def _format_diff_summary(report: Mapping[str, Any]) -> str:
    lines: list[str] = []
    for err in report.get("errors") or []:
        lines.append(f"ERROR: {err}")
    diff = report.get("lock_diff") or {}
    for item in diff.get("missing") or []:
        lines.append(f"  MISSING: {item['package']}=={item['expected']}")
    for item in diff.get("extra") or []:
        lines.append(f"  EXTRA: {item['package']}=={item['actual']}")
    for item in diff.get("version_mismatch") or []:
        lines.append(
            f"  MISMATCH: {item['package']} actual={item['actual']} expected={item['expected']}"
        )
    return "\n".join(lines)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="#663-C1 Colab pinned venv environment probe")
    parser.add_argument("--lock", type=Path, default=DEFAULT_LOCK_FILE, help="Path to modal_lock.txt")
    parser.add_argument("--lock-receipt", type=Path, default=None, help="Optional lock_receipt.json")
    parser.add_argument("--lock-sha256", type=Path, default=None, help="Optional lock.sha256")
    parser.add_argument("--modal-app", type=Path, default=None, help="Optional ml-service/modal_app.py")
    parser.add_argument("--output", type=Path, default=None, help="Optional output JSON report path")
    parser.add_argument("--session-name", type=str, default=None, help="Colab session identifier")
    parser.add_argument(
        "--gpu-type",
        choices=sorted(GPU_NAME_PATTERNS),
        default=None,
        help="GPU this run requested (default: the lock's required GPU, NVIDIA L4)",
    )
    parser.add_argument(
        "--no-require-gpu",
        action="store_true",
        help="Disable GPU == NVIDIA L4 requirement (local CPU tests only)",
    )
    parser.add_argument(
        "--require-env-vars",
        action="store_true",
        help="Require all 3 modal_app.py env vars to be explicitly set",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        result = run_probe_and_validate(
            lock_path=args.lock,
            lock_receipt_path=args.lock_receipt,
            lock_sha256_path=args.lock_sha256,
            modal_app_path=args.modal_app,
            require_gpu=not args.no_require_gpu,
            require_env_vars=args.require_env_vars,
            session_name=args.session_name,
            gpu_type=args.gpu_type,
        )
    except LockError as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2

    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        tmp = args.output.parent / f".{args.output.name}.tmp"
        tmp.write_text(
            json.dumps(result.report, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        tmp.replace(args.output)

    print(json.dumps(result.report, indent=2, sort_keys=True, ensure_ascii=False))
    if not result.ok:
        print(_format_diff_summary(result.report), file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
