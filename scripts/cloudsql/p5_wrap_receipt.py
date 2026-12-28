#!/usr/bin/env python3
"""Card #958 (P5, CR r3 SA #8): External Gate Receipt Wrapper.

Wraps any raw output file produced by sibling PR tools (#963/#969/#976/#980/#982/#986)
without requiring edits to those 6 sibling PRs:
  - Computes exact `sha256:<64-hex>` of the raw file bytes
  - Places `<stem>_raw.json` alongside `<stem>_receipt.json` (verifying byte-for-byte match)
  - Emits the full `p5_receipt_schemas.json` receipt envelope (`schema_version`, `git_sha`,
    `started_at`, `finished_at`, `target`, optional `database_name`, `raw_output_sha256`)
    merged with the required gate payload fields
  - Validates the produced receipt fail-closed via `p5_verify_cutover.validate_external_receipt_envelope`
    and `p5_common.assert_receipt_clean` before returning exit 0.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sys
from pathlib import Path
from typing import Any, Mapping

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import p5_common as common  # noqa: E402
import p5_verify_cutover as verify_cutover  # noqa: E402


def wrap_external_receipt(
    *,
    kind: str,
    raw_file: Path,
    started_at: str,
    finished_at: str,
    target: str,
    git_sha: str | None = None,
    database_name: str | None = None,
    extra_fields: Mapping[str, Any] | None = None,
    out_dir: Path | None = None,
    out_path: Path | None = None,
) -> dict[str, Any]:
    """Compute SHA-256 of `raw_file`, write paired `<name>_raw.json` & `<name>_receipt.json`, and validate."""
    schemas = verify_cutover.load_external_receipt_schemas()
    receipts_map = schemas.get("receipts") or {}
    if kind not in receipts_map:
        raise ValueError(f"Unknown receipt kind {kind!r}; expected one of {sorted(receipts_map)}")
    if not raw_file.is_file():
        raise FileNotFoundError(f"Raw output file not found: {raw_file}")

    rec_schema = receipts_map[kind]
    raw_bytes = raw_file.read_bytes()
    raw_hex = hashlib.sha256(raw_bytes).hexdigest()

    # Start from JSON object fields inside raw_file if raw_file is a JSON dict, then overlay extra_fields.
    payload: dict[str, Any] = {}
    parsed_raw: Any = None
    try:
        parsed_raw = json.loads(raw_bytes.decode("utf-8"))
    except ValueError:  # plain-text tool output
        pass
    if isinstance(parsed_raw, dict):
        payload.update(parsed_raw)
    if extra_fields:
        payload.update(dict(extra_fields))

    # Build canonical envelope (SA #1, SA #2, SA #8, SPEC §8.2 #7).
    # The version that produced the raw output, not the one doing the wrapping.
    effective_sha = str(git_sha or payload.get("git_sha") or "").strip()
    if not effective_sha:
        raise ValueError("--git-sha is required: the raw output does not say which commit produced it")
    target_norm = str(target or "").strip().lower()
    receipt: dict[str, Any] = {
        **payload,
        "schema_version": str(rec_schema["schema_version"]),
        "git_sha": effective_sha,
        "started_at": str(started_at).strip(),
        "finished_at": str(finished_at).strip(),
        "target": target_norm,
        "raw_output_sha256": f"sha256:{raw_hex}",
    }
    if database_name is not None and str(database_name).strip():
        receipt["database_name"] = str(database_name).strip()

    # Verify required payload keys declared in p5_receipt_schemas.json are present.
    req_fields = rec_schema.get("required_fields") or {}
    missing_payload_keys = [k for k in req_fields if k not in receipt]
    if missing_payload_keys:
        raise ValueError(
            f"Missing required payload fields for {kind}: {missing_payload_keys} "
            f"(provide them in the raw JSON or via --fields-json)"
        )

    # Validate envelope fail-closed BEFORE writing!
    problems = verify_cutover.validate_external_receipt_envelope(
        receipt,
        receipt_name=kind,
        expected_schema_version=str(rec_schema["schema_version"]),
        raw_file_sha256=raw_hex,
        raw_payload=parsed_raw,
        check_raw_file=True,
    )
    if problems:
        raise ValueError(f"Receipt envelope validation failed for {kind}: {problems}")

    common.assert_receipt_clean(receipt)

    # Determine output receipt path and companion `<stem>_raw.json` path.
    canonical_filename = str(rec_schema["filename"])
    if out_path is not None:
        receipt_path = out_path
    elif out_dir is not None:
        out_dir.mkdir(parents=True, exist_ok=True)
        receipt_path = out_dir / canonical_filename
    else:
        receipt_path = raw_file.parent / canonical_filename

    if not receipt_path.name.endswith("_receipt.json"):
        raise ValueError(
            f"Output receipt filename must end with '_receipt.json' so companion '_raw.json' pairs cleanly: {receipt_path.name}"
        )
    companion_raw_path = receipt_path.with_name(receipt_path.name.replace("_receipt.json", "_raw.json"))
    receipt_path.parent.mkdir(parents=True, exist_ok=True)
    if raw_file.resolve() != companion_raw_path.resolve():
        shutil.copyfile(raw_file, companion_raw_path)

    # Read back companion raw file bytes to guarantee exact hash match on disk.
    disk_hex = hashlib.sha256(companion_raw_path.read_bytes()).hexdigest()
    if disk_hex != raw_hex:
        raise RuntimeError(f"companion_raw_sha256_mismatch:{disk_hex}!={raw_hex}")

    common.atomic_write_json(receipt_path, receipt)
    return {
        "kind": kind,
        "receipt_path": str(receipt_path),
        "raw_path": str(companion_raw_path),
        "raw_output_sha256": receipt["raw_output_sha256"],
        "receipt": receipt,
    }


def build_arg_parser() -> argparse.ArgumentParser:
    schemas = verify_cutover.load_external_receipt_schemas()
    kinds = sorted((schemas.get("receipts") or {}).keys())
    p = argparse.ArgumentParser(
        description="P5 SA #8 Receipt Wrapper: compute raw_output_sha256 and emit a validated external cutover receipt."
    )
    p.add_argument("--kind", required=True, choices=kinds, help="Receipt kind from p5_receipt_schemas.json")
    p.add_argument("--raw-file", type=Path, required=True, help="Path to raw output file from upstream tool")
    p.add_argument("--git-sha", default=None, help="40-hex commit that produced the raw output (default: the raw output's own git_sha)")
    p.add_argument("--started-at", required=True, help="UTC ISO-8601 start timestamp")
    p.add_argument("--finished-at", required=True, help="UTC ISO-8601 finish timestamp")
    p.add_argument("--target", required=True, choices=("formal", "trial", "local_replay"), help="Target environment")
    p.add_argument(
        "--database-name",
        default=None,
        help="Target DB name (sv_trial_*; mandatory when --target trial)",
    )
    p.add_argument(
        "--fields-json",
        default=None,
        help="Optional path to JSON file or inline JSON object of extra required payload fields",
    )
    out_grp = p.add_mutually_exclusive_group()
    out_grp.add_argument("--out-dir", type=Path, default=None, help="Directory to write <name>_receipt.json + <name>_raw.json")
    out_grp.add_argument("--out", type=Path, default=None, help="Explicit output receipt path (*_receipt.json)")
    return p


def _parse_fields_json(raw: str | None) -> dict[str, Any] | None:
    if not raw:
        return None
    cand = Path(raw)
    text = cand.read_text(encoding="utf-8") if cand.is_file() else raw
    parsed = json.loads(text)
    if not isinstance(parsed, dict):
        raise ValueError("--fields-json must decode to a JSON object")
    return parsed


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    try:
        extra = _parse_fields_json(args.fields_json)
        res = wrap_external_receipt(
            kind=args.kind,
            raw_file=args.raw_file,
            git_sha=args.git_sha,
            started_at=args.started_at,
            finished_at=args.finished_at,
            target=args.target,
            database_name=args.database_name,
            extra_fields=extra,
            out_dir=args.out_dir,
            out_path=args.out,
        )
        print(json.dumps(res["receipt"], indent=2, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(f"ERROR: {common.sanitize_text(str(exc))}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
