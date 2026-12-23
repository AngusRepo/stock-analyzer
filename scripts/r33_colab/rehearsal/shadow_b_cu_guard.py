"""Pre-publish and G-B3 Shadow-B monthly CU sum guard (Card #917 / SPEC Appendix).

Fail-closed invariants:
- Scans every provided `runs_root` (including sibling `runs_root`s, or direct run directories)
  and aggregates ALL same-month `shadow_b` runs' CU (Asia/Taipei UTC+8).
- Refuses publish (BEFORE opening any GCS bucket / 0 GCS writes) if:
  * No `runs_root` is provided, any root is missing/unreadable/duplicated (including symlinks),
    or a runner `.r33_colab_runner.lock` is actively held.
  * Any run directory is missing `session_state.json`, has unreadable/non-object JSON, or
    has an empty `{}` ledger or missing/null/invalid `cumulative_cu`.
  * Any `shadow_b` (or unspecified-stage) run still has an open `active_session`,
    `pending_session`, or active running status (CU unsettled).
  * No same-month `shadow_b` run ledger was found across all provided roots.
  * The sum of same-month `shadow_b` runs' CU strictly exceeds `150.0` (e.g., `150.1` -> refuse;
    `149.9` and `150.0` -> allow).
"""
from __future__ import annotations

from datetime import datetime, timezone
import errno
import fcntl
import json
import math
import os
from pathlib import Path
from typing import Any, Mapping, Sequence

from scripts.r33_colab.runner.ledger import to_taipei_year_month

SHADOW_B_STAGE = "shadow_b"
SHADOW_B_MONTHLY_CU_CAP = 150.0
RUNNER_LOCK_FILENAME = ".r33_colab_runner.lock"
_OPEN_SESSION_STATUSES = frozenset({
    "running",
    "active",
    "pending",
    "waiting_for_l4",
    "in_progress",
    "starting",
})


class ShadowBCuGuardError(ValueError):
    """Fail-closed error raised when Shadow-B monthly CU sum cannot be verified <= 150 CU."""

    def __init__(self, code: str, message: str, *, details: dict[str, Any] | None = None) -> None:
        super().__init__(f"{code}:{message}")
        self.code = str(code)
        self.message = str(message)
        self.details = dict(details or {})


def _parse_finite_non_negative_cu(value: Any, *, field: str, path: Path) -> float:
    if value is None or isinstance(value, bool):
        raise ShadowBCuGuardError(
            "shadow_b_cu_missing_cumulative_cu" if field == "cumulative_cu" else "shadow_b_cu_invalid_field",
            f"{field} is missing or boolean in {path.name}",
            details={"field": field, "path": str(path)},
        )
    try:
        parsed = float(value)
    except (TypeError, ValueError) as exc:
        raise ShadowBCuGuardError(
            "shadow_b_cu_invalid_cumulative_cu" if field == "cumulative_cu" else "shadow_b_cu_invalid_field",
            f"{field} is not numeric ({value!r}) in {path.name}",
            details={"field": field, "path": str(path)},
        ) from exc
    if not math.isfinite(parsed) or parsed < 0.0:
        raise ShadowBCuGuardError(
            "shadow_b_cu_invalid_cumulative_cu" if field == "cumulative_cu" else "shadow_b_cu_invalid_field",
            f"{field} must be finite and >= 0 (got {parsed!r}) in {path.name}",
            details={"field": field, "path": str(path)},
        )
    return round(parsed, 6)


def _probe_runner_lock_unlocked(directory: Path) -> None:
    lock_path = directory / RUNNER_LOCK_FILENAME
    if not lock_path.exists():
        return
    try:
        fd = os.open(str(lock_path), os.O_RDWR)
    except OSError as exc:
        raise ShadowBCuGuardError(
            "shadow_b_cu_lock_unreadable",
            f"Cannot open runner lock {lock_path}: {exc}",
            details={"path": str(lock_path)},
        ) from exc
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in (errno.EACCES, errno.EAGAIN, errno.EWOULDBLOCK):
                raise ShadowBCuGuardError(
                    "shadow_b_cu_session_open",
                    f"Runner lock actively held under {directory}; settle open run before publishing",
                    details={"path": str(lock_path)},
                ) from exc
            raise ShadowBCuGuardError(
                "shadow_b_cu_lock_probe_failed",
                f"Failed to probe runner lock {lock_path}: {exc}",
                details={"path": str(lock_path)},
            ) from exc
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
    finally:
        os.close(fd)


def _load_json_mapping(path: Path, *, code: str) -> dict[str, Any]:
    if not path.is_file():
        raise ShadowBCuGuardError(code, f"Missing ledger file {path}", details={"path": str(path)})
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ShadowBCuGuardError(
            "shadow_b_cu_ledger_unreadable",
            f"Cannot read {path}: {exc}",
            details={"path": str(path)},
        ) from exc
    try:
        parsed = json.loads(raw)
    except ValueError as exc:
        raise ShadowBCuGuardError(
            "shadow_b_cu_ledger_unreadable",
            f"Invalid JSON in {path}: {exc}",
            details={"path": str(path)},
        ) from exc
    if not isinstance(parsed, dict):
        raise ShadowBCuGuardError(
            "shadow_b_cu_ledger_unreadable",
            f"Expected JSON object in {path}",
            details={"path": str(path)},
        )
    return parsed


def _is_direct_run_dir(directory: Path) -> bool:
    for marker in ("session_state.json", "run.json"):
        p = directory / marker
        if p.exists() or p.is_symlink():
            return True
    return False


def _same_resolved_path(path_a: Path, path_b: Path) -> bool:
    if path_a == path_b:
        return True
    try:
        return os.path.samefile(path_a, path_b)
    except OSError:
        return False


def verify_shadow_b_cu_cap(
    runs_roots: Sequence[Path | str],
    *,
    year_month: str | None = None,
    cap_cu: float = SHADOW_B_MONTHLY_CU_CAP,
    check_locks: bool = True,
    require_at_least_one_shadow_b: bool = True,
) -> dict[str, Any]:
    """Verify all same-month `shadow_b` runs across `runs_roots` are settled and sum <= 150.0 CU."""
    if isinstance(runs_roots, (str, bytes, os.PathLike)):
        raise ShadowBCuGuardError(
            "shadow_b_cu_runs_root_invalid",
            "runs_roots must be a sequence of directory paths, not a single string/Path",
        )
    raw_roots = list(runs_roots or ())
    if not raw_roots:
        raise ShadowBCuGuardError(
            "shadow_b_cu_runs_root_required",
            "At least one runs_root directory is required to verify Shadow-B 150 CU cap before publish",
        )

    eff_cap = float(cap_cu)
    if not math.isfinite(eff_cap) or eff_cap <= 0.0:
        raise ShadowBCuGuardError("shadow_b_cu_invalid_cap", f"Invalid CU cap: {cap_cu!r}")
    if eff_cap > SHADOW_B_MONTHLY_CU_CAP + 1e-9:
        raise ShadowBCuGuardError(
            "shadow_b_cu_cap_override_exceeds_spec",
            f"Requested cap {eff_cap} exceeds SPEC Shadow-B hard cap {SHADOW_B_MONTHLY_CU_CAP}",
        )
    eff_cap = round(eff_cap, 6)

    target_ym = to_taipei_year_month(year_month if year_month is not None else datetime.now(timezone.utc))
    if not target_ym:
        raise ShadowBCuGuardError(
            "shadow_b_cu_invalid_month",
            f"Could not resolve valid YYYY-MM year_month from {year_month!r}",
        )

    resolved_roots: list[Path] = []
    seen_run_dirs: list[Path] = []
    discovered_runs: list[tuple[Path, Path]] = []  # (source_root, run_dir)

    for raw_root in raw_roots:
        text = str(raw_root or "").strip()
        if not text:
            raise ShadowBCuGuardError("shadow_b_cu_runs_root_empty", "Empty runs_root path provided")
        root_path = Path(text)
        if not root_path.exists() or not root_path.is_dir():
            raise ShadowBCuGuardError(
                "shadow_b_cu_runs_root_missing",
                f"runs_root directory does not exist or is not a directory: {root_path}",
                details={"path": str(root_path)},
            )
        try:
            root_resolved = root_path.resolve(strict=True)
        except OSError as exc:
            raise ShadowBCuGuardError(
                "shadow_b_cu_runs_root_unreadable",
                f"Cannot resolve runs_root {root_path}: {exc}",
                details={"path": str(root_path)},
            ) from exc

        for prev_root in resolved_roots:
            if _same_resolved_path(prev_root, root_resolved):
                raise ShadowBCuGuardError(
                    "shadow_b_cu_duplicate_runs_root",
                    f"Duplicate runs_root directory supplied: {root_path}",
                    details={"path": str(root_path)},
                )
        resolved_roots.append(root_resolved)

        if check_locks:
            _probe_runner_lock_unlocked(root_resolved)

        if _is_direct_run_dir(root_resolved):
            candidate_dirs = [root_resolved]
        else:
            try:
                children = sorted(root_resolved.iterdir())
            except OSError as exc:
                raise ShadowBCuGuardError(
                    "shadow_b_cu_runs_root_unreadable",
                    f"Cannot list runs_root {root_path}: {exc}",
                    details={"path": str(root_path)},
                ) from exc
            candidate_dirs = []
            for child in children:
                if child.name.startswith("."):
                    continue
                if child.is_symlink() and not child.exists():
                    raise ShadowBCuGuardError(
                        "shadow_b_cu_ledger_unreadable",
                        f"Broken symlink inside runs_root: {child}",
                        details={"path": str(child)},
                    )
                if child.is_dir():
                    candidate_dirs.append(child.resolve(strict=True))
            if not candidate_dirs:
                raise ShadowBCuGuardError(
                    "shadow_b_cu_ledger_missing",
                    f"No run directories found under runs_root: {root_path}",
                    details={"path": str(root_path)},
                )

        for run_dir in candidate_dirs:
            for prev_run in seen_run_dirs:
                if _same_resolved_path(prev_run, run_dir):
                    raise ShadowBCuGuardError(
                        "shadow_b_cu_duplicate_run_dir",
                        f"Duplicate run directory discovered across runs_roots: {run_dir}",
                        details={"path": str(run_dir)},
                    )
            seen_run_dirs.append(run_dir)
            discovered_runs.append((root_resolved, run_dir))

    shadow_b_entries: list[dict[str, Any]] = []
    skipped_other_stage: list[dict[str, Any]] = []
    skipped_other_month: list[dict[str, Any]] = []

    for source_root, run_dir in discovered_runs:
        if check_locks and run_dir != source_root:
            _probe_runner_lock_unlocked(run_dir)

        state_file = run_dir / "session_state.json"
        if not state_file.exists() or state_file.is_symlink() and not state_file.is_file():
            raise ShadowBCuGuardError(
                "shadow_b_cu_ledger_missing",
                f"Missing session_state.json in {run_dir}",
                details={"run_dir": str(run_dir)},
            )
        state_doc = _load_json_mapping(state_file, code="shadow_b_cu_ledger_missing")
        if not state_doc:
            raise ShadowBCuGuardError(
                "shadow_b_cu_empty_ledger",
                f"session_state.json is empty {{}} in {run_dir}",
                details={"run_dir": str(run_dir)},
            )

        run_json_stage = ""
        run_created_at = ""
        run_json_key = ""
        run_file = run_dir / "run.json"
        if run_file.exists() or run_file.is_symlink():
            run_doc = _load_json_mapping(run_file, code="shadow_b_cu_ledger_unreadable")
            run_json_stage = str(run_doc.get("stage") or "").strip()
            run_created_at = str(run_doc.get("created_at") or "").strip()
            run_json_key = str(run_doc.get("run_key") or "").strip()

        state_stage = str(state_doc.get("stage") or "").strip()
        if run_json_stage and state_stage and run_json_stage != state_stage:
            raise ShadowBCuGuardError(
                "shadow_b_cu_stage_mismatch",
                f"Stage mismatch in {run_dir}: run.json={run_json_stage!r} != session_state.json={state_stage!r}",
                details={"run_dir": str(run_dir), "run_json_stage": run_json_stage, "state_stage": state_stage},
            )
        eff_stage = run_json_stage or state_stage
        run_key = str(state_doc.get("run_key") or run_json_key or run_dir.name).strip()

        # Non-shadow_b explicit stages (e.g. shadow_a, env_probe, smoke) do not count toward Shadow-B's 150 CU cap.
        if eff_stage and eff_stage != SHADOW_B_STAGE:
            skipped_other_stage.append({"run_key": run_key, "stage": eff_stage, "run_dir": str(run_dir)})
            continue

        # Fail closed if any shadow_b (or unspecified-stage) run is still open/unsettled!
        if bool(state_doc.get("active_session")):
            raise ShadowBCuGuardError(
                "shadow_b_cu_session_open",
                f"Open active_session in {state_file} (run_key={run_key}); cannot verify settled CU before publish",
                details={"run_key": run_key, "run_dir": str(run_dir), "field": "active_session"},
            )
        if bool(state_doc.get("pending_session")):
            raise ShadowBCuGuardError(
                "shadow_b_cu_session_open",
                f"Open pending_session in {state_file} (run_key={run_key}); cannot verify settled CU before publish",
                details={"run_key": run_key, "run_dir": str(run_dir), "field": "pending_session"},
            )
        raw_status = str(state_doc.get("status") or "").strip().lower()
        if raw_status in _OPEN_SESSION_STATUSES:
            raise ShadowBCuGuardError(
                "shadow_b_cu_session_open",
                f"Run status {raw_status!r} indicates unsettled session in {state_file} (run_key={run_key})",
                details={"run_key": run_key, "run_dir": str(run_dir), "status": raw_status},
            )

        if "cumulative_cu" not in state_doc or state_doc.get("cumulative_cu") is None:
            raise ShadowBCuGuardError(
                "shadow_b_cu_missing_cumulative_cu",
                f"Missing or null cumulative_cu in {state_file} (run_key={run_key})",
                details={"run_key": run_key, "run_dir": str(run_dir)},
            )
        cum_cu = _parse_finite_non_negative_cu(state_doc["cumulative_cu"], field="cumulative_cu", path=state_file)

        raw_monthly = state_doc.get("monthly_cu")
        if raw_monthly is not None:
            if not isinstance(raw_monthly, Mapping):
                raise ShadowBCuGuardError(
                    "shadow_b_cu_invalid_monthly_cu",
                    f"monthly_cu must be a JSON object in {state_file}",
                    details={"run_key": run_key, "run_dir": str(run_dir)},
                )
            parsed_monthly: dict[str, float] = {}
            for m_key, m_val in raw_monthly.items():
                norm_ym = to_taipei_year_month(str(m_key))
                if not norm_ym:
                    raise ShadowBCuGuardError(
                        "shadow_b_cu_invalid_monthly_cu",
                        f"Invalid year_month key {m_key!r} in monthly_cu of {state_file}",
                        details={"run_key": run_key, "run_dir": str(run_dir)},
                    )
                parsed_monthly[norm_ym] = _parse_finite_non_negative_cu(
                    m_val, field=f"monthly_cu[{m_key!r}]", path=state_file
                )
            if parsed_monthly:
                if target_ym not in parsed_monthly:
                    skipped_other_month.append({
                        "run_key": run_key,
                        "stage": eff_stage or SHADOW_B_STAGE,
                        "months": sorted(parsed_monthly),
                        "run_dir": str(run_dir),
                    })
                    continue
                month_val = parsed_monthly[target_ym]
                eff_cu = round(max(month_val, cum_cu), 6) if len(parsed_monthly) == 1 else month_val
                shadow_b_entries.append({
                    "run_key": run_key,
                    "stage": eff_stage or SHADOW_B_STAGE,
                    "year_month": target_ym,
                    "cumulative_cu": cum_cu,
                    "effective_cu": eff_cu,
                    "source_root": str(source_root),
                    "run_dir": str(run_dir),
                })
                continue

        run_month = (
            to_taipei_year_month(state_doc.get("last_session_started_at"))
            or to_taipei_year_month(state_doc.get("updated_at"))
            or to_taipei_year_month(run_created_at)
        )
        if run_month and run_month != target_ym:
            skipped_other_month.append({
                "run_key": run_key,
                "stage": eff_stage or SHADOW_B_STAGE,
                "year_month": run_month,
                "run_dir": str(run_dir),
            })
            continue

        shadow_b_entries.append({
            "run_key": run_key,
            "stage": eff_stage or SHADOW_B_STAGE,
            "year_month": run_month or target_ym,
            "cumulative_cu": cum_cu,
            "effective_cu": cum_cu,
            "source_root": str(source_root),
            "run_dir": str(run_dir),
        })

    if require_at_least_one_shadow_b and not shadow_b_entries:
        raise ShadowBCuGuardError(
            "shadow_b_cu_no_shadow_b_runs_found",
            f"No {SHADOW_B_STAGE} run ledgers found for month {target_ym} across {len(resolved_roots)} root(s)",
            details={
                "year_month": target_ym,
                "runs_roots_checked": [str(p) for p in resolved_roots],
                "skipped_other_stage_count": len(skipped_other_stage),
                "skipped_other_month_count": len(skipped_other_month),
            },
        )

    total_cu = round(sum(float(entry["effective_cu"]) for entry in shadow_b_entries), 6)
    if total_cu > eff_cap:
        raise ShadowBCuGuardError(
            "shadow_b_cu_cap_exceeded",
            f"Same-month {SHADOW_B_STAGE} CU total {total_cu} exceeds hard cap {eff_cap} for {target_ym}",
            details={
                "stage": SHADOW_B_STAGE,
                "year_month": target_ym,
                "total_cu": total_cu,
                "cap_cu": eff_cap,
                "shadow_b_run_count": len(shadow_b_entries),
                "runs": shadow_b_entries,
            },
        )

    return {
        "stage": SHADOW_B_STAGE,
        "year_month": target_ym,
        "cap_cu": eff_cap,
        "total_cu": total_cu,
        "within_cap": True,
        "shadow_b_run_count": len(shadow_b_entries),
        "runs_roots_checked": [str(p) for p in resolved_roots],
        "runs": shadow_b_entries,
        "skipped_other_stage_count": len(skipped_other_stage),
        "skipped_other_month_count": len(skipped_other_month),
    }
