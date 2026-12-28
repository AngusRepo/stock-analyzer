"""Shared primitives for R33 Colab rehearsal gate checks (board#888).

Design invariants:
- Reuse existing repo validators, roster definitions, and C4 FakeD1Client/FakeBucket.
- Fail-closed on missing files, unreadable JSON/artifacts, or unrecognized types.
- Carry full rehearsal provenance (`live_sha`, `cohort_id`, `run_key`, `generated_at`)
  on every gate report JSON so `report.py` can prove all gates belong to one rehearsal.
- Support explicit candidate-list parameterization where allowed (e.g. D7 / 12-27 new candidates).
- Never print or persist GCS bucket names, tokens, or TOTP codes.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
from typing import Any, Mapping, Sequence

import numpy as np

from scripts.r33_colab.poller.redact import redact_sensitive_text
from scripts.r33_colab.verify_publish.common import (
    ensure_controller_on_sys_path,
    is_hex40,
    normalize_rel_path,
    redact_bucket_references,
    sanitize_structure,
)

GATE_REPORT_SCHEMA_VERSION = "r33-colab-rehearsal-gate-v1"
EVIDENCE_VERIFIED = "verified"  # 【已證實】
EVIDENCE_INFERRED = "inferred"  # 【推論】
REHEARSAL_SHADOW_PREFIX_ROOT = "shadow/r33-"

_C4_MODULE_CACHE: dict[Path, Any] = {}


def validate_rehearsal_shadow_prefix(shadow_prefix: str | None) -> str:
    """Require a non-empty rehearsal shadow prefix strictly under `shadow/r33-` (CR r4 F2)."""
    raw = str(shadow_prefix or "").strip().rstrip("/")
    if not raw:
        raise ValueError(
            f"rehearsal_shadow_prefix_required:must_start_with:{REHEARSAL_SHADOW_PREFIX_ROOT}"
        )
    try:
        clean = normalize_rel_path(raw)
    except Exception as exc:  # noqa: BLE001
        raise ValueError(f"rehearsal_shadow_prefix_invalid:{raw!r}:{exc}") from exc
    if not clean.startswith(REHEARSAL_SHADOW_PREFIX_ROOT) or len(clean) <= len(REHEARSAL_SHADOW_PREFIX_ROOT):
        raise ValueError(
            f"rehearsal_shadow_prefix_disallowed:{clean!r}:must_start_with:{REHEARSAL_SHADOW_PREFIX_ROOT}"
        )
    first_seg = clean.split("/", 2)[1]
    if first_seg == "r33-":
        raise ValueError(
            f"rehearsal_shadow_prefix_disallowed:{clean!r}:suffix_after_r33_dash_required"
        )
    return clean


def is_rehearsal_shadow_target(target_path: str) -> bool:
    """Return True iff `target_path` is a normalized relative path under `shadow/r33-<tag>/...` (CR r4 F2)."""
    raw = str(target_path or "").strip()
    if not raw:
        return False
    try:
        clean = normalize_rel_path(raw)
    except Exception:  # noqa: BLE001
        return False
    if not clean.startswith(REHEARSAL_SHADOW_PREFIX_ROOT):
        return False
    parts = clean.split("/")
    # Must be `shadow/r33-<non-empty>/<nested_path>`
    return len(parts) >= 3 and parts[0] == "shadow" and parts[1].startswith("r33-") and len(parts[1]) > 4


@dataclass(frozen=True)
class GateRow:
    """Single structured gate verdict row emitted by every rehearsal checker."""

    gate: str
    passed: bool
    reason: str
    metrics: dict[str, Any] = field(default_factory=dict)
    details: dict[str, Any] = field(default_factory=dict)
    evidence_level: str = EVIDENCE_VERIFIED

    @property
    def status(self) -> str:
        return "PASS" if self.passed else "FAIL"

    def to_dict(self) -> dict[str, Any]:
        level = self.evidence_level if self.evidence_level in {EVIDENCE_VERIFIED, EVIDENCE_INFERRED} else EVIDENCE_VERIFIED
        return {
            "gate": str(self.gate),
            "passed": bool(self.passed),
            "status": self.status,
            "evidence_level": level,
            "metrics": dict(self.metrics),
            "reason": str(self.reason),
            "details": dict(self.details),
        }


def default_repo_root() -> Path:
    """Resolve repository root from scripts/r33_colab/rehearsal/common.py."""
    return Path(__file__).resolve().parents[3]


def resolve_git_head_sha(repo_root: Path | None = None) -> str:
    """Return the 40-char lowercase hex git HEAD commit SHA of `repo_root` (fail-closed)."""
    root = Path(repo_root).resolve() if repo_root is not None else default_repo_root()
    try:
        proc = subprocess.run(
            ["git", "-C", str(root), "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            check=True,
            timeout=10,
        )
    except Exception as exc:  # noqa: BLE001
        raise ValueError(f"checkout_head_sha_unresolvable:{exc}") from exc
    sha = proc.stdout.strip().lower()
    if not is_hex40(sha):
        raise ValueError(f"checkout_head_sha_invalid:{sha!r}")
    return sha


def compute_manifest_checksum(manifest: Mapping[str, Any]) -> str:
    """Compute canonical cohort manifest checksum matching `active8_oof_cohort_materializer._manifest_checksum`."""
    unsigned = {key: value for key, value in manifest.items() if key != "manifest_checksum"}
    payload = json.dumps(unsigned, sort_keys=True, default=str).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def assert_finite_array_payload(payload: Any, *, label: str) -> None:
    """Fail-closed check that `raw_scores`, optional `rank_scores`, and optional `targets` are all finite.

    Guards against identical NaN/Inf arrays short-circuiting to byte-identical Grade E.
    """
    for field_name in ("raw_scores", "rank_scores", "targets"):
        arr = getattr(payload, field_name, None)
        if arr is None:
            continue
        arr_f = np.asarray(arr, dtype=np.float64).reshape(-1)
        if arr_f.size == 0:
            raise ValueError(f"empty_array_values:{label}:{field_name}")
        if not bool(np.all(np.isfinite(arr_f))):
            non_finite_count = int(np.sum(~np.isfinite(arr_f)))
            raise ValueError(f"non_finite_values:{label}:{field_name}:count={non_finite_count}")


def sanitize_report_payload(payload: Any, *, bucket_name: str | None = None) -> Any:
    """Redact bucket names, tokens, and TOTP codes recursively from any JSON payload."""
    cleaned = sanitize_structure(payload, bucket_name=bucket_name)

    def _walk(obj: Any) -> Any:
        if isinstance(obj, str):
            text = redact_bucket_references(obj, bucket_name=bucket_name)
            return redact_sensitive_text(text)
        if isinstance(obj, list):
            return [_walk(x) for x in obj]
        if isinstance(obj, tuple):
            return [_walk(x) for x in obj]
        if isinstance(obj, dict):
            return {str(k): _walk(v) for k, v in obj.items()}
        return obj

    return _walk(cleaned)


def build_gate_report(
    *,
    script: str,
    input_dir: Path | str | None,
    gates: Sequence[GateRow],
    inferred_notes: Sequence[str] = (),
    metadata: Mapping[str, Any] | None = None,
    live_sha: str | None = None,
    cohort_id: str | None = None,
    run_key: str | None = None,
    generated_at: str | None = None,
    bucket_name: str | None = None,
) -> dict[str, Any]:
    """Assemble the canonical structured JSON report emitted by every gate script."""
    gate_dicts = [g.to_dict() for g in gates]
    overall_passed = bool(gate_dicts) and all(g["passed"] for g in gate_dicts)
    ts = str(generated_at).strip() if generated_at is not None and str(generated_at).strip() else datetime.now(timezone.utc).isoformat()
    norm_live_sha = str(live_sha).strip().lower() if live_sha is not None and str(live_sha).strip() else None
    norm_cohort = str(cohort_id).strip() if cohort_id is not None and str(cohort_id).strip() else None
    norm_run_key = str(run_key).strip() if run_key is not None and str(run_key).strip() else None
    payload: dict[str, Any] = {
        "schema_version": GATE_REPORT_SCHEMA_VERSION,
        "script": str(script),
        "generated_at": ts,
        "live_sha": norm_live_sha,
        "cohort_id": norm_cohort,
        "run_key": norm_run_key,
        "input_dir": str(input_dir) if input_dir is not None else None,
        "overall_passed": overall_passed,
        "overall_status": "PASS" if overall_passed else "FAIL",
        "gates": gate_dicts,
        "inferred_notes": [str(note) for note in inferred_notes if str(note).strip()],
        "metadata": dict(metadata or {}),
    }
    return sanitize_report_payload(payload, bucket_name=bucket_name)


def write_gate_report(report: Mapping[str, Any], output_path: Path | None = None) -> str:
    """Serialize report deterministically as JSON and optionally write it to disk."""
    rendered = json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    if output_path is not None:
        target = Path(output_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(rendered, encoding="utf-8")
    return rendered


def load_json_strict(path: Path, *, label: str) -> dict[str, Any]:
    """Read a JSON object fail-closed; raises ValueError with a machine-readable code."""
    file_path = Path(path)
    if not file_path.is_file():
        raise ValueError(f"missing_file:{label}:{file_path.name}")
    try:
        raw = file_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ValueError(f"unreadable_file:{label}:{file_path.name}:{exc}") from exc
    try:
        parsed = json.loads(raw)
    except ValueError as exc:
        raise ValueError(f"invalid_json:{label}:{file_path.name}:{exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(f"json_not_object:{label}:{file_path.name}")
    return parsed


def parse_candidate_list(
    *,
    candidates_csv: str | None = None,
    candidates_file: Path | None = None,
) -> tuple[str, ...] | None:
    """Parse an explicit candidate list from `--candidates` or `--candidates-file`.

    Supports:
    - Comma-separated string: `"ModernNCA,MASTER,MASTER_RESID3"`
    - JSON list file: `["ModernNCA", "MASTER"]`
    - JSON object file with `candidates` or `models` list key
    - Newline-delimited plain text file (ignoring blank lines and `#` comments)
    """
    if candidates_csv is not None and candidates_file is not None:
        raise ValueError("candidate_list_conflict:specify_only_one_of_candidates_or_candidates_file")
    if candidates_csv is None and candidates_file is None:
        return None

    items: list[str] = []
    if candidates_csv is not None:
        for tok in str(candidates_csv).split(","):
            cleaned = tok.strip()
            if cleaned:
                items.append(cleaned)
        if not items:
            raise ValueError("candidate_list_empty:candidates_csv")
    elif candidates_file is not None:
        path = Path(candidates_file)
        if not path.is_file():
            raise ValueError(f"missing_file:candidates_file:{path.name}")
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as exc:
            raise ValueError(f"unreadable_file:candidates_file:{path.name}:{exc}") from exc
        if path.suffix.lower() == ".json":
            try:
                parsed = json.loads(text)
            except ValueError as exc:
                raise ValueError(f"invalid_json:candidates_file:{path.name}:{exc}") from exc
            if isinstance(parsed, list):
                raw_list = parsed
            elif isinstance(parsed, Mapping):
                raw_list = parsed.get("candidates") if isinstance(parsed.get("candidates"), list) else parsed.get("models")
                if not isinstance(raw_list, list):
                    raise ValueError(f"candidate_list_invalid_schema:{path.name}")
            else:
                raise ValueError(f"candidate_list_invalid_schema:{path.name}")
            for entry in raw_list:
                cleaned = str(entry or "").strip()
                if not cleaned:
                    raise ValueError(f"candidate_list_blank_entry:{path.name}")
                items.append(cleaned)
        else:
            for line in text.splitlines():
                cleaned = line.strip()
                if cleaned and not cleaned.startswith("#"):
                    items.append(cleaned)
        if not items:
            raise ValueError(f"candidate_list_empty:{path.name}")

    deduped = tuple(dict.fromkeys(items))
    return deduped


def load_live_roster(
    repo_root: Path | None = None,
    *,
    disabled_families: Sequence[str] | None = None,
    explicit_challenger_slots: Sequence[str] | None = None,
    challengers_disabled: bool = False,
) -> dict[str, Any]:
    """Dynamically import live R33 roster from `ml-controller/services/alpha_model_roster.py`.

    Never hardcodes candidate counts (15 / 21 / 23 / 30). Respects SPEC V2/V6 env exclusions:
    - `disabled_families` (`R33_FAMILY_DISABLED`): excludes only the family body itself.
    - `challengers_disabled` (`R33_OOF_CHALLENGERS_DISABLED=1`): excludes all challengers.
    - `explicit_challenger_slots` (`R33_OOF_CHALLENGER_MODELS`): restricts challengers to named slots/aliases.
    """
    ensure_controller_on_sys_path(repo_root)
    from services import alpha_model_roster as roster

    all_families = tuple(str(m) for m in roster.R33_MODELS)
    all_challengers = tuple(str(m) for m in roster.R33_CHALLENGER_MODELS)
    all_candidates = tuple(str(m) for m in roster.R33_CANDIDATE_MODELS)
    slots_map = {str(k): str(v) for k, v in roster.R33_CHALLENGER_SLOTS.items()}
    retired_slots = {str(k): str(v) for k, v in roster.R33_RETIRED_CHALLENGER_SLOTS.items()}

    disabled_set = {str(m).strip() for m in (disabled_families or ()) if str(m).strip()}
    unknown_disabled = sorted(disabled_set - set(all_families))
    if unknown_disabled:
        raise ValueError(f"unknown_disabled_families:{','.join(unknown_disabled)}")
    active_families = tuple(m for m in all_families if m not in disabled_set)

    if challengers_disabled:
        active_challengers: tuple[str, ...] = ()
    elif explicit_challenger_slots is not None:
        resolved_ch: list[str] = []
        valid_ch_names = set(all_challengers)
        for token in explicit_challenger_slots:
            clean = str(token or "").strip()
            if not clean:
                continue
            if clean in slots_map:
                name = slots_map[clean]
            elif clean in valid_ch_names:
                name = clean
            else:
                raise ValueError(f"unknown_challenger_selector:{clean}")
            if name not in resolved_ch:
                resolved_ch.append(name)
        active_challengers = tuple(resolved_ch)
    else:
        active_challengers = all_challengers

    active_candidates = (*active_families, *active_challengers)
    return {
        "all_families": all_families,
        "all_challengers": all_challengers,
        "all_candidates": all_candidates,
        "active_families": active_families,
        "active_challengers": active_challengers,
        "active_candidates": active_candidates,
        "challenger_slots": slots_map,
        "retired_challenger_slots": retired_slots,
    }


def load_c4_fakes(repo_root: Path | None = None) -> tuple[type, type]:
    """Reuse `FakeD1Client` and `FakeBucket` directly from `ml-controller/tests/test_external_producer_c4.py`.

    Uses explicit file-path loading so `ml-service/tests` never shadows `ml-controller/tests`
    when `PYTHONPATH` includes both directories.
    """
    root = Path(repo_root).resolve() if repo_root is not None else default_repo_root()
    ensure_controller_on_sys_path(root)
    c4_path = root / "ml-controller" / "tests" / "test_external_producer_c4.py"
    if not c4_path.is_file():
        raise ValueError(f"missing_file:test_external_producer_c4:{c4_path}")

    cached = _C4_MODULE_CACHE.get(c4_path)
    if cached is not None:
        return cached.FakeD1Client, cached.FakeBucket

    mod_name = "_r33_rehearsal_c4_fakes"
    spec = importlib.util.spec_from_file_location(mod_name, str(c4_path))
    if spec is None or spec.loader is None:
        raise ValueError(f"unreadable_module:test_external_producer_c4:{c4_path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = module
    spec.loader.exec_module(module)
    _C4_MODULE_CACHE[c4_path] = module
    return module.FakeD1Client, module.FakeBucket


def hydrate_fake_bucket_from_dir(
    root_dir: Path,
    *,
    strip_prefix: str | None = None,
    repo_root: Path | None = None,
) -> Any:
    """Load all files under `root_dir` into a fresh C4 `FakeBucket` without touching GCS."""
    base = Path(root_dir).resolve()
    if not base.is_dir():
        raise ValueError(f"missing_directory:bucket_root:{base}")
    _, FakeBucket = load_c4_fakes(repo_root)
    store: dict[str, bytes] = {}
    clean_strip = normalize_rel_path(strip_prefix.strip().rstrip("/")) if strip_prefix and strip_prefix.strip() else None

    for fp in sorted(base.rglob("*")):
        if not fp.is_file():
            continue
        rel = normalize_rel_path(fp.relative_to(base).as_posix())
        if clean_strip is not None:
            prefix_slash = f"{clean_strip}/"
            if rel.startswith(prefix_slash):
                rel = rel[len(prefix_slash):]
        store[rel] = fp.read_bytes()
    return FakeBucket(store)
