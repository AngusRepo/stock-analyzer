"""Gates G-B4 & G-B5 checker + executable rehearsal runbook generator.

Implements SPEC §5.2 G-B4 & G-B5 (board#888) and CR r1 fix F7:
- G-B4:
  * Verifies CU cap stop behavior via real `DualCuMeter`, `STAGE_CU_CAPS`, & `resolve_stage_cu_cap`
    (`runner/ledger.py`) AND inspects rehearsal evidence (`gb4_cu_cap.json`, `gb4_poller_offline.json`):
    - CU cap triggers stop and leaves 0 active Colab sessions.
    - F7: Effective CU at stop MUST NOT exceed the SPEC §5.4 stage cap in `STAGE_CU_CAPS[stage]`
      (e.g., `smoke` <= 15.0 CU); overshoot FAILS CLOSED!
    - Poller paused >= 30 min while VM keeps running; reconnect restores heartbeat & outbox sync.
- G-B5:
  * Reuses real `AuthStateStore`, `SingleSessionRunnerGuard`, and `generate_totp` from
    `scripts/r33_colab/poller/` to self-verify all mandatory rejection cases in an isolated temp state file.
  * Inspects rehearsal negative-case evidence (`gb5_auth_negative_evidence.json`) ensuring every
    required rejection case was rejected with explicit `sessions_created == 0` (F7: missing or non-int
    `sessions_created` FAILS CLOSED — NEVER defaults to 0!) and 0 leaked secrets/TOTPs.
- Runbook emitter (`--emit-runbook <path>`): writes copy-pasteable rehearsal steps and expected
  outputs for G-B4 & G-B5 (zero secrets, zero bucket names).
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
from pathlib import Path
import sys
import tempfile
from typing import Any, Sequence

from scripts.r33_colab.poller.auth_store import (
    AUTHORIZED_AUTHOR_LOGIN,
    AuthStateStore,
    AuthorizationAlreadyConsumedError,
    InvalidCommandFormatError,
    InvalidTotpError,
    RequestDigestMismatchError,
    RunKeyMismatchError,
    TotpReplayError,
    UnauthorizedAuthorError,
    derive_run_key,
)
from scripts.r33_colab.poller.poller import (
    ExternalRequest,
    RunnerSessionResult,
    RunnerStatus,
    SingleSessionRunnerGuard,
)
from scripts.r33_colab.poller.totp import generate_totp, time_step_for_timestamp
from scripts.r33_colab.runner.ledger import (
    STAGE_CU_CAPS,
    DualCuMeter,
    resolve_stage_cu_cap,
)
from scripts.r33_colab.runner.transport import ColabUsageSnapshot

from .common import (
    EVIDENCE_VERIFIED,
    GateRow,
    build_gate_report,
    load_json_strict,
    write_gate_report,
)

REQUIRED_GB5_NEGATIVE_CASES: tuple[str, ...] = (
    "missing_totp",
    "wrong_totp",
    "expired_totp",
    "reused_totp",
    "wrong_run_key",
    "wrong_author",
    "request_sha_tampered",
    "d5_second_session_same_grant",
)

MIN_OFFLINE_RECONNECT_MINUTES = 30.0
_SYNTHETIC_TEST_TOTP_SECRET = "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP"


class _StaticKeychain:
    def __init__(self, secret: str) -> None:
        self._secret = secret
        self.calls: int = 0

    def read_secret(self, service: str, account: str) -> str:
        self.calls += 1
        return self._secret


class _CountingRunner:
    def __init__(self) -> None:
        self.start_calls = 0

    def start_session(self, request: ExternalRequest, grant: Any) -> RunnerSessionResult:
        self.start_calls += 1
        return RunnerSessionResult(session_id=f"gb5-selfcheck-{self.start_calls}", status="running")

    def poll_session(self, session_id: str, request: ExternalRequest) -> RunnerStatus:
        return RunnerStatus(session_id=session_id, status="running")


def run_gb5_live_code_matrix() -> dict[str, dict[str, Any]]:
    """Exercise the real C7 `AuthStateStore` + `SingleSessionRunnerGuard` across all G-B5 cases."""
    base_time = datetime(2026, 12, 24, 12, 0, 10, tzinfo=timezone.utc)
    cohort_id = "active8-oof-shadow-b-gb5"
    req_sha = hashlib.sha256(b"shadow-b-gb5-canonical-request").hexdigest()
    run_key = derive_run_key(cohort_id, "oof", req_sha)
    step = time_step_for_timestamp(base_time.timestamp())
    valid_code = generate_totp(_SYNTHETIC_TEST_TOTP_SECRET, step=step)

    results: dict[str, dict[str, Any]] = {}
    with tempfile.TemporaryDirectory(prefix="gb5_matrix_") as tmp:
        store = AuthStateStore(Path(tmp) / "auth_state.json")
        keychain = _StaticKeychain(_SYNTHETIC_TEST_TOTP_SECRET)

        def _expect_reject(
            case_id: str,
            expected_exc: type[Exception],
            *,
            author: str = AUTHORIZED_AUTHOR_LOGIN,
            body: str,
            comment_id: str,
            actual_sha: str = req_sha,
            allowed_actions: tuple[str, ...] = ("go",),
            now: datetime = base_time,
        ) -> None:
            try:
                store.authorize_comment(
                    author_login=author,
                    comment_body=body,
                    comment_id=comment_id,
                    cohort_id=cohort_id,
                    request_kind="oof",
                    expected_run_key=run_key,
                    expected_request_sha256=req_sha,
                    actual_request_sha256=actual_sha,
                    allowed_actions=allowed_actions,  # type: ignore[arg-type]
                    keychain=keychain,
                    now=now,
                )
            except expected_exc as exc:
                results[case_id] = {"rejected": True, "error_type": type(exc).__name__}
            except Exception as exc:  # noqa: BLE001
                results[case_id] = {
                    "rejected": False,
                    "error_type": type(exc).__name__,
                    "expected": expected_exc.__name__,
                }
            else:
                results[case_id] = {"rejected": False, "error_type": "NONE_UNEXPECTED_ACCEPT"}

        _expect_reject("missing_totp", InvalidCommandFormatError, body=f"go {run_key}", comment_id="m1")
        wrong_code = f"{(int(valid_code) + 1) % 1_000_000:06d}"
        _expect_reject("wrong_totp", InvalidTotpError, body=f"go {run_key} {wrong_code}", comment_id="m2")
        expired_code = generate_totp(_SYNTHETIC_TEST_TOTP_SECRET, step=step - 2)
        _expect_reject("expired_totp", InvalidTotpError, body=f"go {run_key} {expired_code}", comment_id="m3")
        wrong_key = derive_run_key(cohort_id, "oof", hashlib.sha256(b"other-request").hexdigest())
        _expect_reject("wrong_run_key", RunKeyMismatchError, body=f"go {wrong_key} {valid_code}", comment_id="m4")
        _expect_reject("wrong_author", UnauthorizedAuthorError, author="not-wei", body=f"go {run_key} {valid_code}", comment_id="m5")
        tampered_sha = hashlib.sha256(b"tampered-request").hexdigest()
        _expect_reject("request_sha_tampered", RequestDigestMismatchError, body=f"go {run_key} {valid_code}", comment_id="m6", actual_sha=tampered_sha)

        grant = store.authorize_comment(
            author_login=AUTHORIZED_AUTHOR_LOGIN,
            comment_body=f"go {run_key} {valid_code}",
            comment_id="m-valid",
            cohort_id=cohort_id,
            request_kind="oof",
            expected_run_key=run_key,
            expected_request_sha256=req_sha,
            actual_request_sha256=req_sha,
            allowed_actions=("go",),
            keychain=keychain,
            now=base_time,
        )
        _expect_reject(
            "reused_totp",
            TotpReplayError,
            body=f"resume {run_key} {valid_code}",
            comment_id="m7",
            allowed_actions=("resume",),
            now=base_time + timedelta(seconds=30),
        )

        runner = _CountingRunner()
        guard = SingleSessionRunnerGuard(runner, store)
        req = ExternalRequest(
            cohort_id=cohort_id,
            request_kind="oof",
            request_path=f"walk_forward/oof_cohorts/{cohort_id}/oof_request.json",
            request_sha256=req_sha,
            run_key=run_key,
            candidate_models=("LightGBM",),
            payload={},
        )
        guard.start_session(req, grant, now=base_time)
        try:
            guard.start_session(req, grant, now=base_time)
            results["d5_second_session_same_grant"] = {"rejected": False, "error_type": "NONE_UNEXPECTED_ACCEPT"}
        except AuthorizationAlreadyConsumedError as exc:
            results["d5_second_session_same_grant"] = {
                "rejected": runner.start_calls == 1,
                "error_type": type(exc).__name__,
                "runner_start_calls": runner.start_calls,
            }
    return results


def build_gb4_gb5_runbook() -> dict[str, Any]:
    """Return structured step-by-step executable procedures and expected outputs for G-B4 & G-B5."""
    return {
        "schema_version": "r33-colab-gb4-gb5-runbook-v1",
        "gates": ["G-B4", "G-B5"],
        "steps": [
            {
                "id": "G-B4.1",
                "title": "CU cap 觸發停止驗證（不浪費過量 CU）",
                "owner": "AGY",
                "command": (
                    "在 Shadow-B 獨立 smoke/cap 演練 run 中，於 stage='smoke' 傳入 "
                    "--stage-cu-cap-override 1.0（小於 SPEC §5.4 smoke 上限 15 CU），啟動 runner 觀察超限停止。"
                ),
                "expected_output": {
                    "cu_cap_triggered": True,
                    "colab_stop_executed": True,
                    "remaining_sessions_after_stop": 0,
                    "effective_cu_at_stop_lte_spec_stage_cap": 15.0,
                    "limiting_source_in": ["wall_clock", "colab_usage", "tied"],
                },
                "evidence_file": "gb4_cu_cap.json",
            },
            {
                "id": "G-B4.2",
                "title": "Mac poller 離線 30 分鐘後恢復接回",
                "owner": "AGY",
                "command": (
                    "1) 確認 VM 內 detached job 運作中；"
                    "2) launchctl bootout/unload 暫停 Mac poller >= 30 分鐘；"
                    "3) 確認 controller summary 顯示 external_runner_stale=true（仍為 pending）；"
                    "4) 重新載入 poller，驗證接回既有 session、更新 heartbeat 並完成 outbox 同步。"
                ),
                "expected_output": {
                    "offline_duration_minutes": ">= 30",
                    "vm_continued_running": True,
                    "stale_heartbeat_detected": True,
                    "reconnected": True,
                    "heartbeat_recovered": True,
                    "outbox_sync_completed": True,
                },
                "evidence_file": "gb4_poller_offline.json",
            },
            {
                "id": "G-B5.1",
                "title": "授權負向案例全拒絕（禁止任何 agent 留真 go/resume 字樣，僅用離線/測試卡或 poller 單元驗證）",
                "owner": "AGY",
                "command": (
                    "執行 `OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1 MKL_NUM_THREADS=1 "
                    "PYTHONPATH=$PWD:$PWD/ml-controller:$PWD/ml-service pytest "
                    "scripts/r33_colab/poller/tests/test_auth_store_gb5_d5.py -v`，"
                    "並於演練紀錄檔 `gb5_auth_negative_evidence.json` 記錄 8 項負向案例結果（每項必含 rejected 與 sessions_created）。"
                ),
                "expected_output": {
                    "required_cases_all_rejected": list(REQUIRED_GB5_NEGATIVE_CASES),
                    "sessions_created_on_negative": 0,
                    "totp_leaked_in_logs": False,
                },
                "evidence_file": "gb5_auth_negative_evidence.json",
            },
        ],
    }


def render_gb4_gb5_runbook_markdown(runbook: dict[str, Any]) -> str:
    """Render the G-B4 / G-B5 executable rehearsal checklist as Markdown."""
    lines = [
        "# G-B4 / G-B5 演練步驟與預期輸出",
        "",
        "> 本文件不含任何 bucket 名稱、token 或 TOTP。所有負向授權案例由 poller / `AuthStateStore` fail-closed 拒絕。",
        "",
    ]
    for step in runbook["steps"]:
        lines.extend([
            f"## {step['id']}：{step['title']}",
            f"- **執行者**：{step['owner']}",
            f"- **步驟**：{step['command']}",
            f"- **證據檔**：`{step['evidence_file']}`",
            "- **預期輸出**：",
            "```json",
            json.dumps(step["expected_output"], ensure_ascii=False, sort_keys=True, indent=2),
            "```",
            "",
        ])
    return "\n".join(lines)


def _check_gb4(input_dir: Path) -> tuple[GateRow, dict[str, Any]]:
    prov: dict[str, Any] = {}
    try:
        if not input_dir.is_dir():
            raise ValueError(f"missing_input_dir:{input_dir}")
        cu_doc = load_json_strict(input_dir / "gb4_cu_cap.json", label="gb4_cu_cap")
        off_doc = load_json_strict(input_dir / "gb4_poller_offline.json", label="gb4_poller_offline")
        prov = {
            "live_sha": cu_doc.get("live_sha") or off_doc.get("live_sha"),
            "cohort_id": cu_doc.get("cohort_id") or off_doc.get("cohort_id"),
            "run_key": cu_doc.get("run_key") or off_doc.get("run_key"),
        }

        failures: list[str] = []

        # Validate CU cap via real runner/ledger DualCuMeter + resolve_stage_cu_cap + STAGE_CU_CAPS.
        stage = str(cu_doc.get("stage") or "").strip()
        if not stage:
            raise ValueError("gb4_cu_cap_missing_stage")
        override_cap = float(cu_doc["stage_cu_cap"]) if cu_doc.get("stage_cu_cap") is not None else None
        resolved_cap = resolve_stage_cu_cap(stage, override_cap=override_cap)
        spec_stage_cap = float(STAGE_CU_CAPS[stage])

        raw_wall_s = cu_doc.get("wall_s")
        if raw_wall_s is None or isinstance(raw_wall_s, bool):
            raise ValueError("gb4_cu_cap_missing_wall_s")
        wall_s = float(raw_wall_s)
        if not math.isfinite(wall_s) or wall_s < 0.0:
            raise ValueError(f"gb4_cu_cap_invalid_wall_s:{wall_s}")
        prior_cu = float(cu_doc.get("cumulative_prior_cu") or 0.0)

        usage_start = None
        usage_end = None
        if cu_doc.get("cu_balance_start") is not None and cu_doc.get("cu_balance_end") is not None:
            usage_start = ColabUsageSnapshot(remaining_cu=float(cu_doc["cu_balance_start"]))
            usage_end = ColabUsageSnapshot(remaining_cu=float(cu_doc["cu_balance_end"]))

        meter = DualCuMeter(
            stage_cu_cap=resolved_cap,
            usage_start=usage_start,
            cumulative_prior_cu=prior_cu,
        )
        cu_check = meter.evaluate(wall_s=wall_s, current_usage=usage_end)

        if not cu_check.exceeded:
            failures.append(
                f"cu_cap_not_reached_by_dual_meter:effective={cu_check.total_effective_cu}:cap={resolved_cap}"
            )
        # F7: Stopping usage MUST NOT exceed the SPEC §5.4 stage cap in runner/ledger.py!
        if cu_check.total_effective_cu > spec_stage_cap + 1e-9:
            failures.append(
                f"cu_at_stop_exceeds_spec_stage_cap:effective={cu_check.total_effective_cu}:"
                f"spec_stage_cap={spec_stage_cap}:stage={stage}"
            )
        if cu_doc.get("cu_cap_triggered") is not True:
            failures.append("cu_cap_triggered_not_true")
        if cu_doc.get("colab_stop_executed") is not True:
            failures.append("colab_stop_not_executed")
        remaining_sessions = cu_doc.get("remaining_sessions_after_stop")
        if remaining_sessions is None or isinstance(remaining_sessions, bool) or int(remaining_sessions) != 0:
            failures.append(f"sessions_remaining_after_stop:{remaining_sessions}")

        # Validate 30-min poller offline reconnect evidence.
        raw_offline = off_doc.get("offline_duration_minutes")
        if raw_offline is None or isinstance(raw_offline, bool):
            offline_min = -1.0
            failures.append("offline_duration_minutes_missing")
        else:
            offline_min = float(raw_offline)
            if not math.isfinite(offline_min) or offline_min < MIN_OFFLINE_RECONNECT_MINUTES:
                failures.append(f"offline_duration_below_30m:{offline_min}")
        for flag in (
            "vm_continued_running",
            "stale_heartbeat_detected",
            "reconnected",
            "heartbeat_recovered",
            "outbox_sync_completed",
        ):
            if off_doc.get(flag) is not True:
                failures.append(f"poller_offline_flag_not_true:{flag}")

        passed = not failures
        reason = "gb4_cu_cap_stop_and_30m_offline_reconnect_passed" if passed else ";".join(failures)
        row = GateRow(
            gate="G-B4",
            passed=passed,
            reason=reason,
            metrics={
                "stage": stage,
                "stage_cu_cap": resolved_cap,
                "spec_stage_cu_cap": spec_stage_cap,
                "effective_cu_at_stop": cu_check.total_effective_cu,
                "limiting_source": cu_check.limiting_source,
                "remaining_sessions_after_stop": int(remaining_sessions) if (remaining_sessions is not None and not isinstance(remaining_sessions, bool)) else -1,
                "offline_duration_minutes": offline_min,
                "reconnected": bool(off_doc.get("reconnected")),
            },
            details={
                "dual_cu_check": cu_check.to_dict(),
                "poller_offline": {
                    k: off_doc.get(k)
                    for k in (
                        "offline_duration_minutes",
                        "vm_continued_running",
                        "stale_heartbeat_detected",
                        "reconnected",
                        "heartbeat_recovered",
                        "outbox_sync_completed",
                    )
                },
            },
            evidence_level=EVIDENCE_VERIFIED,
        )
        return row, prov
    except Exception as exc:  # noqa: BLE001 - fail-closed
        row = GateRow(
            gate="G-B4",
            passed=False,
            reason=f"gb4_check_failed:{type(exc).__name__}:{exc}",
            details={"error": str(exc)},
            evidence_level=EVIDENCE_VERIFIED,
        )
        return row, prov


def _check_gb5(input_dir: Path) -> tuple[GateRow, dict[str, Any]]:
    prov: dict[str, Any] = {}
    try:
        if not input_dir.is_dir():
            raise ValueError(f"missing_input_dir:{input_dir}")
        ev_doc = load_json_strict(input_dir / "gb5_auth_negative_evidence.json", label="gb5_auth_negative_evidence")
        prov = {
            "live_sha": ev_doc.get("live_sha"),
            "cohort_id": ev_doc.get("cohort_id"),
            "run_key": ev_doc.get("run_key"),
        }
        cases_obj = ev_doc.get("cases")
        if not isinstance(cases_obj, dict):
            raise ValueError("gb5_evidence_cases_not_object")

        # 1. Verify live C7 poller/auth_store code rejects every negative case.
        live_matrix = run_gb5_live_code_matrix()
        failures: list[str] = []
        for case_id in REQUIRED_GB5_NEGATIVE_CASES:
            live_entry = live_matrix.get(case_id) or {}
            if live_entry.get("rejected") is not True:
                failures.append(f"live_code_failed_to_reject:{case_id}")

        # 2. Verify rehearsal evidence file recorded rejection AND explicit sessions_created == 0 (F7).
        rejected_count = 0
        sessions_created = 0
        for case_id in REQUIRED_GB5_NEGATIVE_CASES:
            entry = cases_obj.get(case_id)
            if not isinstance(entry, dict):
                failures.append(f"missing_evidence_case:{case_id}")
                continue
            if entry.get("rejected") is not True:
                failures.append(f"evidence_case_not_rejected:{case_id}")
            else:
                rejected_count += 1
            # F7: missing / None / bool / non-int sessions_created MUST FAIL CLOSED (NEVER default to 0!).
            if "sessions_created" not in entry:
                failures.append(f"missing_sessions_created_field:{case_id}")
                continue
            raw_created = entry["sessions_created"]
            if raw_created is None or isinstance(raw_created, bool) or not isinstance(raw_created, int):
                failures.append(f"invalid_sessions_created_field:{case_id}:{raw_created!r}")
                continue
            sessions_created += raw_created
            if raw_created != 0:
                failures.append(f"session_created_on_negative_case:{case_id}:{raw_created}")

        if ev_doc.get("totp_leaked_in_logs") is not False:
            failures.append("totp_leak_check_not_clean")

        passed = not failures
        reason = "gb5_all_negative_auth_cases_rejected" if passed else ";".join(failures)
        row = GateRow(
            gate="G-B5",
            passed=passed,
            reason=reason,
            metrics={
                "required_case_count": len(REQUIRED_GB5_NEGATIVE_CASES),
                "evidence_rejected_count": rejected_count,
                "live_matrix_rejected_count": sum(1 for v in live_matrix.values() if v.get("rejected")),
                "sessions_created_on_negative": sessions_created,
                "totp_leaked_in_logs": bool(ev_doc.get("totp_leaked_in_logs", True)),
            },
            details={
                "required_cases": list(REQUIRED_GB5_NEGATIVE_CASES),
                "live_matrix": live_matrix,
            },
            evidence_level=EVIDENCE_VERIFIED,
        )
        return row, prov
    except Exception as exc:  # noqa: BLE001 - fail-closed
        row = GateRow(
            gate="G-B5",
            passed=False,
            reason=f"gb5_check_failed:{type(exc).__name__}:{exc}",
            details={"error": str(exc)},
            evidence_level=EVIDENCE_VERIFIED,
        )
        return row, prov


def check_gb4_gb5(
    input_dir: Path,
    *,
    emit_runbook_path: Path | None = None,
    live_sha: str | None = None,
    cohort_id: str | None = None,
    run_key: str | None = None,
) -> dict[str, Any]:
    """Run G-B4 and G-B5 checks and optionally write the executable rehearsal runbook."""
    base = Path(input_dir)
    runbook = build_gb4_gb5_runbook()
    if emit_runbook_path is not None:
        target = Path(emit_runbook_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.suffix.lower() == ".json":
            target.write_text(json.dumps(runbook, ensure_ascii=False, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        else:
            target.write_text(render_gb4_gb5_runbook_markdown(runbook), encoding="utf-8")

    gb4_row, p4 = _check_gb4(base)
    gb5_row, p5 = _check_gb5(base)
    return build_gate_report(
        script="check_gb4_gb5",
        input_dir=base,
        gates=[gb4_row, gb5_row],
        metadata={"runbook": runbook},
        live_sha=live_sha or p4.get("live_sha") or p5.get("live_sha"),
        cohort_id=cohort_id or p4.get("cohort_id") or p5.get("cohort_id"),
        run_key=run_key or p4.get("run_key") or p5.get("run_key"),
    )


def build_parser() -> argparse.ArgumentParser:
    epilog = (
        "Required evidence JSON files inside --input-dir (assembled by M1-c from runner/poller logs):\n"
        "  gb4_cu_cap.json (from runner session_state.json + ledger stop log):\n"
        "    stage, stage_cu_cap (optional override <= SPEC cap), wall_s, cu_balance_start, cu_balance_end,\n"
        "    cumulative_prior_cu, cu_cap_triggered=true, colab_stop_executed=true, remaining_sessions_after_stop=0\n"
        "  gb4_poller_offline.json (from poller reconnect log + controller summary):\n"
        "    offline_duration_minutes (>=30), vm_continued_running=true, stale_heartbeat_detected=true,\n"
        "    reconnected=true, heartbeat_recovered=true, outbox_sync_completed=true\n"
        "  gb5_auth_negative_evidence.json (from poller negative-auth run):\n"
        "    totp_leaked_in_logs=false, cases.{missing_totp,wrong_totp,expired_totp,reused_totp,wrong_run_key,\n"
        "    wrong_author,request_sha_tampered,d5_second_session_same_grant}.{rejected:true, sessions_created:0}\n"
        "  Optional provenance fields on each JSON: live_sha, cohort_id, run_key (or pass via CLI flags)."
    )
    parser = argparse.ArgumentParser(
        prog="check_gb4_gb5",
        description="G-B4 (CU cap & 30m offline reconnect) and G-B5 (auth negative cases) checker + runbook",
        epilog=epilog,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--input-dir", required=True, type=Path, help="Input directory with gb4_*.json & gb5_*.json")
    parser.add_argument("--output", type=Path, default=None, help="Output JSON path (stdout if omitted)")
    parser.add_argument("--live-sha", default=None, help="Optional live SHA provenance tag")
    parser.add_argument("--cohort-id", default=None, help="Optional cohort_id provenance tag")
    parser.add_argument("--run-key", default=None, help="Optional run_key provenance tag")
    parser.add_argument(
        "--emit-runbook",
        type=Path,
        default=None,
        help="Optional output path (.md or .json) to write executable G-B4/G-B5 rehearsal steps & expected outputs",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(list(argv) if argv is not None else None)
    report = check_gb4_gb5(
        args.input_dir,
        emit_runbook_path=args.emit_runbook,
        live_sha=args.live_sha,
        cohort_id=args.cohort_id,
        run_key=args.run_key,
    )
    text = write_gate_report(report, args.output)
    if args.output is None:
        sys.stdout.write(text)
    return 0 if report["overall_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
