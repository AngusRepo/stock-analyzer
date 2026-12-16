"""End-to-end state-machine tests for ColabPoller (F1, F2, Wei AQ, S2, S4, S5, zero-leakage)."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import logging
from pathlib import Path
from typing import Any, Sequence

import pytest

from scripts.r33_colab.poller.auth_store import (
    AUTHORIZED_AUTHOR_LOGIN,
    AuthStateStore,
    derive_run_key,
)
from scripts.r33_colab.poller.poller import (
    ColabPoller,
    ConfirmationCardRef,
    CuBalanceSnapshot,
    ExternalRequest,
    IssueComment,
    RunnerSessionResult,
    RunnerStatus,
    compute_request_sha256,
)
from scripts.r33_colab.poller.totp import generate_totp

FAKE_TOTP_SECRET = "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP"
FAKE_BUCKET_NAME = "stockvision-secret-models-bucket-test"
COHORT_ID = "active8-2026-01-19-2026-11-27-tr60-te21"

FIFTEEN_MODELS = [
    "lightgbm",
    "extratrees",
    "tabm",
    "gnn",
    "timexer",
    "patchtst",
    "itransformer",
    "alstm",
]
SEVEN_CHALLENGERS = [
    "lightgbm_mkt0",
    "extratrees_mkt0",
    "extratrees_mkt9",
    "extratrees_mkt16",
    "extratrees_mkt18",
    "tabm_mkt9",
    "lightgbm_noetf",
]


class _FakeGcsStore:
    def __init__(self) -> None:
        self.objects: dict[str, dict[str, Any]] = {}
        self.fail_writes: bool = False

    def put(self, path: str, payload: dict[str, Any]) -> None:
        self.objects[path] = dict(payload)

    def list_paths(self, prefix: str) -> list[str]:
        return sorted(p for p in self.objects if p.startswith(prefix))

    def read_json(self, path: str) -> dict[str, Any] | None:
        val = self.objects.get(path)
        return dict(val) if val is not None else None

    def exists(self, path: str) -> bool:
        return path in self.objects

    def write_json(self, path: str, payload: dict[str, Any]) -> None:
        if self.fail_writes:
            raise RuntimeError(f"gcs_write_failed:gs://{FAKE_BUCKET_NAME}/{path}")
        self.objects[path] = dict(payload)


class _FakeBoardClient:
    def __init__(self) -> None:
        self.next_issue = 800
        self.issues: dict[int, dict[str, Any]] = {}
        self.comments: dict[int, list[IssueComment]] = {}
        self.posted_comments: list[tuple[int, str]] = []
        self.done_issues: list[tuple[int, str | None, bool]] = []

    def create_confirmation_issue(
        self,
        *,
        title: str,
        body: str,
        labels: Sequence[str] = (),
    ) -> ConfirmationCardRef:
        num = self.next_issue
        self.next_issue += 1
        item_id = f"PVTI_{num}"
        url = f"https://github.com/AngusRepo/stockvision-board/issues/{num}"
        self.issues[num] = {"title": title, "body": body, "labels": tuple(labels), "url": url}
        self.comments[num] = []
        return ConfirmationCardRef(issue_number=num, issue_url=url, project_item_id=item_id)

    def add_external_comment(self, issue_number: int, comment: IssueComment) -> None:
        self.comments.setdefault(issue_number, []).append(comment)

    def list_issue_comments(self, issue_number: int) -> list[IssueComment]:
        return list(self.comments.get(issue_number, []))

    def post_issue_comment(self, issue_number: int, body: str) -> None:
        self.posted_comments.append((issue_number, body))
        cid = f"poller-{len(self.posted_comments)}"
        self.comments.setdefault(issue_number, []).append(
            IssueComment(comment_id=cid, author_login="AngusRepo", body=body)
        )

    def mark_issue_done(
        self,
        issue_number: int,
        *,
        project_item_id: str | None = None,
        close_issue: bool = True,
    ) -> None:
        self.done_issues.append((issue_number, project_item_id, close_issue))


class _FakeDiscord:
    def __init__(self) -> None:
        self.messages: list[str] = []
        self.fail_send: bool = False

    def send_message(self, content: str) -> None:
        if self.fail_send:
            raise RuntimeError("discord_webhook_503")
        self.messages.append(content)


class _FakeKeychain:
    def read_secret(self, service: str, account: str) -> str:
        return FAKE_TOTP_SECRET


class _FakeCuProvider:
    def get_cu_balance(self) -> CuBalanceSnapshot:
        return CuBalanceSnapshot(remaining_cu=312.5, summary="Colab Ultra monthly pool")


class _FakeRunner:
    def __init__(self) -> None:
        self.start_calls: list[tuple[str, str]] = []
        self.session_states: dict[str, RunnerStatus] = {}
        self.active_sessions: set[str] = set()
        self._counter = 0

    def start_session(self, request: ExternalRequest, grant) -> RunnerSessionResult:
        self._counter += 1
        sid = f"colab-sess-{self._counter}"
        self.start_calls.append((request.run_key, grant.grant_id))
        self.active_sessions.add(sid)
        self.session_states[sid] = RunnerStatus(session_id=sid, status="running", cu_used=2.5)
        return RunnerSessionResult(session_id=sid, status="running", cu_used=2.5)

    def poll_session(self, session_id: str, request: ExternalRequest) -> RunnerStatus:
        return self.session_states[session_id]


class _Clock:
    def __init__(self, start: datetime) -> None:
        self.current = start

    def now(self) -> datetime:
        return self.current

    def advance(self, seconds: int) -> None:
        self.current = self.current + timedelta(seconds=seconds)


def _make_comment(
    comment_id: str,
    author: str,
    body: str,
    created_at: datetime,
    *,
    updated_at: datetime | None = None,
) -> IssueComment:
    created_iso = created_at.isoformat()
    updated_iso = (updated_at or created_at).isoformat()
    return IssueComment(
        comment_id=comment_id,
        author_login=author,
        body=body,
        created_at=created_iso,
        updated_at=updated_iso,
    )


def _seed_oof_request(gcs: _FakeGcsStore, cohort_id: str = COHORT_ID) -> tuple[str, str]:
    payload: dict[str, Any] = {
        "cohort_id": cohort_id,
        "models": list(FIFTEEN_MODELS),
        "challenger_models": list(SEVEN_CHALLENGERS),
        "prep_gcs_prefix": f"gs://{FAKE_BUCKET_NAME}/prep/2026-12-04",
        "windows": [{"window_id": f"w{i}"} for i in range(1, 8)],
    }
    req_sha = compute_request_sha256(payload)
    req_doc = {**payload, "request_sha256": req_sha}
    req_path = f"walk_forward/oof_cohorts/{cohort_id}/oof_request.json"
    dispatch_path = f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json"
    gcs.put(req_path, req_doc)
    gcs.put(
        dispatch_path,
        {
            "status": "external_requested",
            "producer": "colab",
            "request_path": req_path,
            "request_sha256": req_sha,
        },
    )
    run_key = derive_run_key(cohort_id, "oof", req_sha)
    return run_key, req_sha


def _seed_full_fit_request(
    gcs: _FakeGcsStore,
    cohort_id: str = COHORT_ID,
    cutoff: str = "2026-11-27",
    run_id: str = "ff-run-001",
) -> tuple[str, str]:
    payload: dict[str, Any] = {
        "cohort_id": cohort_id,
        "run_id": run_id,
        "knowledge_cutoff_date": cutoff,
        "release_models": ["lightgbm", "extratrees", "tabm", "gnn"],
    }
    req_sha = compute_request_sha256(payload)
    req_doc = {**payload, "request_sha256": req_sha}
    req_path = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.{run_id}.request.json"
    receipt_path = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.json"
    gcs.put(req_path, req_doc)
    gcs.put(
        receipt_path,
        {
            "status": "dispatched",
            "cohort_id": cohort_id,
            "knowledge_cutoff_date": cutoff,
            "run_id": run_id,
            "retry_required": True,
            "dispatch": {
                "orchestrator_result": {
                    "producer": "colab",
                    "request_path": req_path,
                    "request_sha256": req_sha,
                }
            },
        },
    )
    run_key = derive_run_key(cohort_id, "full_fit", req_sha)
    return run_key, req_sha


def _build_poller(
    tmp_path: Path,
    *,
    gcs: _FakeGcsStore,
    board: _FakeBoardClient,
    discord: _FakeDiscord,
    runner: _FakeRunner,
    clock: _Clock,
    dry_run: bool = False,
    max_failed_totp_attempts: int = 5,
) -> tuple[ColabPoller, list[str], Path]:
    state_path = tmp_path / "poller_state.json"
    logger = logging.getLogger(f"test.poller.{tmp_path.name}")
    logger.handlers.clear()
    logger.filters.clear()
    logger.propagate = False
    logger.setLevel(logging.INFO)
    captured_logs: list[str] = []

    class _CaptureHandler(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            captured_logs.append(record.getMessage())

    logger.addHandler(_CaptureHandler())

    poller = ColabPoller(
        gcs_store=gcs,
        board_client=board,
        discord_notifier=discord,
        runner_client=runner,
        auth_store=AuthStateStore(state_path),
        keychain=_FakeKeychain(),
        cu_provider=_FakeCuProvider(),
        bucket_names=(FAKE_BUCKET_NAME,),
        max_failed_totp_attempts=max_failed_totp_attempts,
        dry_run=dry_run,
        now_fn=clock.now,
        logger=logger,
    )
    return poller, captured_logs, state_path


def _assert_zero_leakage(
    *,
    logs: list[str],
    board: _FakeBoardClient,
    discord: _FakeDiscord,
    state_path: Path,
    forbidden_values: Sequence[str],
) -> None:
    surfaces: list[str] = list(logs) + list(discord.messages)
    for issue in board.issues.values():
        surfaces.append(issue["title"])
        surfaces.append(issue["body"])
    for _num, body in board.posted_comments:
        surfaces.append(body)
    if state_path.exists():
        surfaces.append(state_path.read_text(encoding="utf-8"))

    for secret in forbidden_values:
        for text in surfaces:
            assert secret not in text, f"Sensitive leak detected: {secret!r} found in {text!r}"


def test_e2e_oof_lifecycle_rejects_bad_auth_then_runs_completes_and_moves_done(tmp_path: Path) -> None:
    gcs = _FakeGcsStore()
    board = _FakeBoardClient()
    discord = _FakeDiscord()
    runner = _FakeRunner()
    clock = _Clock(datetime(2026, 12, 16, 10, 0, 10, tzinfo=timezone.utc))

    run_key, req_sha = _seed_oof_request(gcs)
    poller, logs, state_path = _build_poller(
        tmp_path, gcs=gcs, board=board, discord=discord, runner=runner, clock=clock
    )

    # Tick 1: scans oof_request.json and opens confirmation card.
    r1 = poller.poll_once()
    assert r1.scanned_requests == 1
    assert r1.cards_opened == [run_key]
    assert len(board.issues) == 1
    issue_num = next(iter(board.issues))
    card_body = board.issues[issue_num]["body"]
    assert COHORT_ID in card_body
    assert req_sha in card_body
    assert run_key in card_body
    assert "312.50 CU" in card_body
    assert "`15`" in card_body
    for model in FIFTEEN_MODELS + SEVEN_CHALLENGERS:
        assert model in card_body
    assert len(discord.messages) == 1

    # Tick 2: invalid authorization attempts are all rejected (with card + Discord notifications);
    # 4 author-valid failures stay below the 5-attempt lockout threshold, and third-party does not count.
    valid_code = generate_totp(FAKE_TOTP_SECRET, timestamp=clock.now().timestamp())
    wrong_code = f"{(int(valid_code) + 7) % 1_000_000:06d}"
    board.add_external_comment(issue_num, _make_comment("c-1", "attacker", f"go {run_key} {valid_code}", clock.now()))
    board.add_external_comment(issue_num, _make_comment("c-2", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key}", clock.now()))
    board.add_external_comment(issue_num, _make_comment("c-3", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {wrong_code}", clock.now()))
    board.add_external_comment(issue_num, _make_comment("c-4", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {valid_code} extra", clock.now()))
    board.add_external_comment(issue_num, _make_comment("c-5", AUTHORIZED_AUTHOR_LOGIN, f"go wrong-key-1234 {valid_code}", clock.now()))

    r2 = poller.poll_once()
    assert len(r2.rejected_authorizations) == 5
    assert runner.start_calls == []
    assert len(board.posted_comments) == 5
    assert len(discord.messages) == 6  # 1 open + 5 rejections

    # Tick 3: valid Wei comment starts exactly 1 session and writes external_heartbeat.json.
    board.add_external_comment(issue_num, _make_comment("c-6", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {valid_code}", clock.now()))
    r3 = poller.poll_once()
    assert r3.sessions_started == [run_key]
    assert len(runner.start_calls) == 1
    hb = gcs.read_json(f"walk_forward/oof_cohorts/{COHORT_ID}/external_heartbeat.json")
    assert hb is not None
    assert hb["schema_version"] == "r33-external-heartbeat-v1"
    assert hb["authorized_at"] == clock.now().isoformat()
    assert hb["session_id"] == "colab-sess-1"
    assert board.done_issues == []

    # Tick 4: session completes -> reports to card & Discord and moves card to Done.
    runner.active_sessions.discard("colab-sess-1")
    runner.session_states["colab-sess-1"] = RunnerStatus(
        session_id="colab-sess-1",
        status="completed",
        cu_used=34.2,
        detail=f"manifest uploaded to gs://{FAKE_BUCKET_NAME}/done",
    )
    r4 = poller.poll_once()
    assert r4.runs_completed == [run_key]
    assert len(board.done_issues) == 1
    assert board.done_issues[0][0] == issue_num
    assert board.done_issues[0][2] is True

    _assert_zero_leakage(
        logs=logs,
        board=board,
        discord=discord,
        state_path=state_path,
        forbidden_values=(FAKE_BUCKET_NAME, FAKE_TOTP_SECRET, valid_code, wrong_code),
    )


def test_f1_resume_restarts_authorized_at_in_heartbeat(tmp_path: Path) -> None:
    """F1: Re-authorization via resume MUST update record.authorized_at and restart 36h clock."""
    gcs = _FakeGcsStore()
    board = _FakeBoardClient()
    discord = _FakeDiscord()
    runner = _FakeRunner()
    clock = _Clock(datetime(2026, 12, 16, 11, 0, 10, tzinfo=timezone.utc))

    run_key, _sha = _seed_oof_request(gcs)
    poller, logs, state_path = _build_poller(
        tmp_path, gcs=gcs, board=board, discord=discord, runner=runner, clock=clock
    )

    poller.poll_once()
    issue_num = next(iter(board.issues))

    t0 = clock.now()
    code_1 = generate_totp(FAKE_TOTP_SECRET, timestamp=t0.timestamp())
    board.add_external_comment(issue_num, _make_comment("c-1", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {code_1}", t0))
    poller.poll_once()
    assert len(runner.start_calls) == 1
    hb0 = gcs.read_json(f"walk_forward/oof_cohorts/{COHORT_ID}/external_heartbeat.json")
    assert hb0 is not None and hb0["authorized_at"] == t0.isoformat()

    # Interrupt mid-run.
    runner.active_sessions.discard("colab-sess-1")
    runner.session_states["colab-sess-1"] = RunnerStatus(
        session_id="colab-sess-1", status="interrupted", cu_used=12.4, detail="vm_preempted_at_w3"
    )
    r_int = poller.poll_once()
    assert r_int.runs_interrupted == [run_key]
    assert board.done_issues == []

    # 20 hours later: Wei posts resume comment; poller polls 120s after comment.
    clock.advance(20 * 3600)
    comment_time = clock.now()
    code_2 = generate_totp(FAKE_TOTP_SECRET, timestamp=comment_time.timestamp())

    # Replaying code_1 or using `go` MUST fail.
    board.add_external_comment(issue_num, _make_comment("c-2", AUTHORIZED_AUTHOR_LOGIN, f"resume {run_key} {code_1}", comment_time))
    board.add_external_comment(issue_num, _make_comment("c-3", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {code_2}", comment_time))
    r_bad = poller.poll_once()
    assert len(r_bad.rejected_authorizations) == 2
    assert len(runner.start_calls) == 1

    # Valid resume comment posted at comment_time, polled 120s later at t1.
    board.add_external_comment(issue_num, _make_comment("c-4", AUTHORIZED_AUTHOR_LOGIN, f"resume {run_key} {code_2}", comment_time))
    clock.advance(120)
    t1 = clock.now()
    r_resumed = poller.poll_once()
    assert r_resumed.sessions_started == [run_key]
    assert len(runner.start_calls) == 2

    # Next 5-minute running heartbeat MUST carry t1 (the resume authorization time), NOT t0!
    clock.advance(300)
    poller.poll_once()
    hb1 = gcs.read_json(f"walk_forward/oof_cohorts/{COHORT_ID}/external_heartbeat.json")
    assert hb1 is not None
    assert hb1["authorized_at"] == t1.isoformat()
    assert hb1["authorized_at"] != t0.isoformat()

    # Session #2 finishes -> moves card to Done.
    runner.active_sessions.discard("colab-sess-2")
    runner.session_states["colab-sess-2"] = RunnerStatus(session_id="colab-sess-2", status="completed", cu_used=28.0)
    r_done = poller.poll_once()
    assert r_done.runs_completed == [run_key]
    assert len(board.done_issues) == 1

    _assert_zero_leakage(
        logs=logs,
        board=board,
        discord=discord,
        state_path=state_path,
        forbidden_values=(FAKE_BUCKET_NAME, FAKE_TOTP_SECRET, code_1, code_2),
    )


@pytest.mark.parametrize("delay_s", [0, 45, 120, 240, 299])
def test_f2_delayed_poll_up_to_299s_succeeds_and_anchors_authorized_at_to_poll_time(
    tmp_path: Path, delay_s: int
) -> None:
    """F2: Wei posts a fresh TOTP at T; launchd StartInterval=300 runs at T+delay_s."""
    gcs = _FakeGcsStore()
    board = _FakeBoardClient()
    discord = _FakeDiscord()
    runner = _FakeRunner()
    clock = _Clock(datetime(2026, 12, 16, 10, 0, 5, tzinfo=timezone.utc))

    run_key, _sha = _seed_oof_request(gcs)
    poller, logs, state_path = _build_poller(
        tmp_path, gcs=gcs, board=board, discord=discord, runner=runner, clock=clock
    )
    poller.poll_once()
    issue_num = next(iter(board.issues))

    comment_time = clock.now()
    code = generate_totp(FAKE_TOTP_SECRET, timestamp=comment_time.timestamp())
    board.add_external_comment(
        issue_num,
        _make_comment("c-delay", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {code}", comment_time),
    )

    clock.advance(delay_s)
    poll_time = clock.now()
    rep = poller.poll_once()
    assert rep.sessions_started == [run_key]
    assert rep.rejected_authorizations == []
    assert len(runner.start_calls) == 1

    hb = gcs.read_json(f"walk_forward/oof_cohorts/{COHORT_ID}/external_heartbeat.json")
    assert hb is not None
    assert hb["authorized_at"] == poll_time.isoformat()

    _assert_zero_leakage(
        logs=logs,
        board=board,
        discord=discord,
        state_path=state_path,
        forbidden_values=(FAKE_BUCKET_NAME, FAKE_TOTP_SECRET, code),
    )


def test_f2_comment_older_than_15m_rejected_with_safe_card_and_discord_reply(tmp_path: Path) -> None:
    """F2: Comment polled 16 minutes after creation MUST be rejected with card & Discord notice."""
    gcs = _FakeGcsStore()
    board = _FakeBoardClient()
    discord = _FakeDiscord()
    runner = _FakeRunner()
    clock = _Clock(datetime(2026, 12, 16, 10, 0, 5, tzinfo=timezone.utc))

    run_key, _sha = _seed_oof_request(gcs)
    poller, logs, state_path = _build_poller(
        tmp_path, gcs=gcs, board=board, discord=discord, runner=runner, clock=clock
    )
    poller.poll_once()
    issue_num = next(iter(board.issues))
    discord_before = len(discord.messages)

    comment_time = clock.now()
    code = generate_totp(FAKE_TOTP_SECRET, timestamp=comment_time.timestamp())
    board.add_external_comment(
        issue_num,
        _make_comment("c-stale", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {code}", comment_time),
    )

    clock.advance(16 * 60)  # 16 minutes > 15 min cap
    rep = poller.poll_once()
    assert rep.sessions_started == []
    assert runner.start_calls == []
    assert len(rep.rejected_authorizations) == 1
    assert rep.rejected_authorizations[0]["reason"] == "comment_expired_gt_15m"

    # Confirmation card and Discord BOTH receive a safe rejection reply with reason code only.
    assert len(board.posted_comments) == 1
    assert "comment_expired_gt_15m" in board.posted_comments[0][1]
    assert len(discord.messages) == discord_before + 1
    assert "comment_expired_gt_15m" in discord.messages[-1]

    _assert_zero_leakage(
        logs=logs,
        board=board,
        discord=discord,
        state_path=state_path,
        forbidden_values=(FAKE_BUCKET_NAME, FAKE_TOTP_SECRET, code),
    )


def test_f2_edited_comment_and_missing_timestamp_rejected_with_reply(tmp_path: Path) -> None:
    gcs = _FakeGcsStore()
    board = _FakeBoardClient()
    discord = _FakeDiscord()
    runner = _FakeRunner()
    clock = _Clock(datetime(2026, 12, 16, 10, 30, 5, tzinfo=timezone.utc))

    run_key, _sha = _seed_oof_request(gcs)
    poller, logs, state_path = _build_poller(
        tmp_path, gcs=gcs, board=board, discord=discord, runner=runner, clock=clock
    )
    poller.poll_once()
    issue_num = next(iter(board.issues))

    code = generate_totp(FAKE_TOTP_SECRET, timestamp=clock.now().timestamp())
    # 1. Edited comment (updated_at != created_at)
    board.add_external_comment(
        issue_num,
        _make_comment(
            "c-edited",
            AUTHORIZED_AUTHOR_LOGIN,
            f"go {run_key} {code}",
            clock.now(),
            updated_at=clock.now() + timedelta(seconds=3),
        ),
    )
    # 2. Comment missing created_at
    board.add_external_comment(
        issue_num,
        IssueComment("c-no-ts", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {code}", created_at="", updated_at=""),
    )

    rep = poller.poll_once()
    assert runner.start_calls == []
    reasons = [item["reason"] for item in rep.rejected_authorizations]
    assert reasons == ["comment_edited_rejected", "comment_created_at_missing"]
    assert len(board.posted_comments) == 2

    _assert_zero_leakage(
        logs=logs,
        board=board,
        discord=discord,
        state_path=state_path,
        forbidden_values=(FAKE_BUCKET_NAME, FAKE_TOTP_SECRET, code),
    )


def test_wei_aq_part2_full_fit_never_reuses_live_oof_session_requires_own_totp(tmp_path: Path) -> None:
    """Wei 2026-12-16 AQ (SPEC §9): Even if OOF session is still active, full-fit MUST NOT run without TOTP."""
    gcs = _FakeGcsStore()
    board = _FakeBoardClient()
    discord = _FakeDiscord()
    runner = _FakeRunner()
    clock = _Clock(datetime(2026, 12, 16, 12, 0, 10, tzinfo=timezone.utc))

    oof_key, _ = _seed_oof_request(gcs)
    poller, logs, state_path = _build_poller(
        tmp_path, gcs=gcs, board=board, discord=discord, runner=runner, clock=clock
    )
    poller.poll_once()
    oof_issue = next(iter(board.issues))

    code_1 = generate_totp(FAKE_TOTP_SECRET, timestamp=clock.now().timestamp())
    board.add_external_comment(
        oof_issue, _make_comment("c-1", AUTHORIZED_AUTHOR_LOGIN, f"go {oof_key} {code_1}", clock.now())
    )
    poller.poll_once()
    assert len(runner.start_calls) == 1

    # OOF session is STILL active (running or just finished with VM still listed active).
    assert "colab-sess-1" in runner.active_sessions

    # Part 2 full-fit request arrives while OOF session is alive -> MUST open its own confirmation card,
    # NEVER auto-start without Wei's fresh TOTP!
    ff_key, _ = _seed_full_fit_request(gcs)
    r_ff_open = poller.poll_once()
    assert r_ff_open.cards_opened == [ff_key]
    assert r_ff_open.sessions_started == []
    assert len(runner.start_calls) == 1

    ff_issue = max(board.issues)
    assert ff_issue != oof_issue

    # Next poll without TOTP -> still MUST NOT start.
    r_still_waiting = poller.poll_once()
    assert r_still_waiting.sessions_started == []
    assert len(runner.start_calls) == 1

    # Wei supplies a fresh TOTP for the full-fit card -> starts new full-fit session.
    clock.advance(60)
    code_2 = generate_totp(FAKE_TOTP_SECRET, timestamp=clock.now().timestamp())
    board.add_external_comment(
        ff_issue, _make_comment("c-ff-go", AUTHORIZED_AUTHOR_LOGIN, f"go {ff_key} {code_2}", clock.now())
    )
    clock.advance(100)
    r_ff_start = poller.poll_once()
    assert r_ff_start.sessions_started == [ff_key]
    assert len(runner.start_calls) == 2

    hb = gcs.read_json(f"walk_forward/oof_cohorts/{COHORT_ID}/external_heartbeat.json")
    assert hb is not None
    assert hb["run_key"] == ff_key
    assert hb["authorized_at"] == clock.now().isoformat()

    _assert_zero_leakage(
        logs=logs,
        board=board,
        discord=discord,
        state_path=state_path,
        forbidden_values=(FAKE_BUCKET_NAME, FAKE_TOTP_SECRET, code_1, code_2),
    )


def test_s2_card_locks_after_consecutive_failed_totp_and_third_party_cannot_dos(tmp_path: Path) -> None:
    """S2: Third-party spam does not lock Wei's card; N consecutive failed TOTP attempts lock the card."""
    gcs = _FakeGcsStore()
    board = _FakeBoardClient()
    discord = _FakeDiscord()
    runner = _FakeRunner()
    clock = _Clock(datetime(2026, 12, 16, 13, 0, 10, tzinfo=timezone.utc))

    run_key, _ = _seed_oof_request(gcs)
    poller, logs, state_path = _build_poller(
        tmp_path,
        gcs=gcs,
        board=board,
        discord=discord,
        runner=runner,
        clock=clock,
        max_failed_totp_attempts=3,
    )
    poller.poll_once()
    issue_num = next(iter(board.issues))

    # 1. Six third-party attempts MUST NOT lock Wei's card.
    valid_code = generate_totp(FAKE_TOTP_SECRET, timestamp=clock.now().timestamp())
    for i in range(6):
        board.add_external_comment(
            issue_num,
            _make_comment(f"atk-{i}", "random-attacker", f"go {run_key} {valid_code}", clock.now()),
        )
    r_atk = poller.poll_once()
    assert len(r_atk.rejected_authorizations) == 6
    assert r_atk.cards_locked == []
    assert runner.start_calls == []

    # 2. Three wrong TOTP attempts from AngusRepo lock the card and send lock alert.
    wrong_code = f"{(int(valid_code) + 13) % 1_000_000:06d}"
    for i in range(3):
        board.add_external_comment(
            issue_num,
            _make_comment(f"bad-{i}", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {wrong_code}", clock.now()),
        )
    r_lock = poller.poll_once()
    assert r_lock.cards_locked == [run_key]
    assert runner.start_calls == []
    assert any("安全鎖卡告警" in msg for msg in discord.messages)

    # 3. Even after restart, a valid TOTP on the locked card MUST be rejected.
    restarted_poller, _, _ = _build_poller(
        tmp_path,
        gcs=gcs,
        board=board,
        discord=discord,
        runner=runner,
        clock=clock,
        max_failed_totp_attempts=3,
    )
    clock.advance(30)
    fresh_valid = generate_totp(FAKE_TOTP_SECRET, timestamp=clock.now().timestamp())
    board.add_external_comment(
        issue_num,
        _make_comment("valid-after-lock", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {fresh_valid}", clock.now()),
    )
    r_after = restarted_poller.poll_once()
    assert r_after.sessions_started == []
    assert runner.start_calls == []
    assert r_after.rejected_authorizations[-1]["reason"] == "card_locked_too_many_failed_totp"

    _assert_zero_leakage(
        logs=logs,
        board=board,
        discord=discord,
        state_path=state_path,
        forbidden_values=(FAKE_BUCKET_NAME, FAKE_TOTP_SECRET, valid_code, wrong_code, fresh_valid),
    )


def test_s4_notification_and_heartbeat_failures_do_not_abort_state_transition(tmp_path: Path) -> None:
    gcs = _FakeGcsStore()
    board = _FakeBoardClient()
    discord = _FakeDiscord()
    runner = _FakeRunner()
    clock = _Clock(datetime(2026, 12, 16, 14, 0, 10, tzinfo=timezone.utc))

    run_key, _ = _seed_oof_request(gcs)
    poller, _, state_path = _build_poller(
        tmp_path, gcs=gcs, board=board, discord=discord, runner=runner, clock=clock
    )
    poller.poll_once()
    issue_num = next(iter(board.issues))

    # Simulate both Discord and GCS heartbeat writes failing right after start_session.
    discord.fail_send = True
    gcs.fail_writes = True

    code = generate_totp(FAKE_TOTP_SECRET, timestamp=clock.now().timestamp())
    board.add_external_comment(
        issue_num, _make_comment("c-1", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {code}", clock.now())
    )
    rep = poller.poll_once()
    assert rep.sessions_started == [run_key]
    assert len(runner.start_calls) == 1
    rec = AuthStateStore(state_path).get_run(run_key)
    assert rec is not None
    assert rec.status == "running"
    assert rec.active_session_id == "colab-sess-1"


def test_s5_abandoned_dispatch_closes_awaiting_confirmation_card(tmp_path: Path) -> None:
    gcs = _FakeGcsStore()
    board = _FakeBoardClient()
    discord = _FakeDiscord()
    runner = _FakeRunner()
    clock = _Clock(datetime(2026, 12, 16, 14, 30, 10, tzinfo=timezone.utc))

    run_key, _ = _seed_oof_request(gcs)
    poller, _, state_path = _build_poller(
        tmp_path, gcs=gcs, board=board, discord=discord, runner=runner, clock=clock
    )
    poller.poll_once()
    issue_num = next(iter(board.issues))
    assert board.done_issues == []

    # Controller marks dispatch external_abandoned (D11 rollback).
    gcs.put(
        f"walk_forward/oof_cohorts/{COHORT_ID}/dispatch.json",
        {"status": "external_abandoned", "producer": "colab"},
    )
    rep = poller.poll_once()
    assert rep.cards_abandoned_closed == [run_key]
    assert len(board.done_issues) == 1
    assert board.done_issues[0][0] == issue_num
    rec = AuthStateStore(state_path).get_run(run_key)
    assert rec is not None and rec.status == "abandoned"


def test_e2e_tampered_gcs_request_abandoned_and_dry_run(tmp_path: Path) -> None:
    gcs = _FakeGcsStore()
    board = _FakeBoardClient()
    discord = _FakeDiscord()
    runner = _FakeRunner()
    clock = _Clock(datetime(2026, 12, 16, 14, 0, 10, tzinfo=timezone.utc))

    run_key, _ = _seed_oof_request(gcs)

    # Dry-run produces zero side effects.
    dry_poller, _, _ = _build_poller(
        tmp_path / "dry", gcs=gcs, board=board, discord=discord, runner=runner, clock=clock, dry_run=True
    )
    r_dry = dry_poller.poll_once()
    assert r_dry.scanned_requests == 1
    assert board.issues == {}
    assert discord.messages == []
    assert runner.start_calls == []

    # Open card in live mode, then tamper with oof_request.json on GCS.
    poller, _, _ = _build_poller(
        tmp_path / "live", gcs=gcs, board=board, discord=discord, runner=runner, clock=clock
    )
    poller.poll_once()
    issue_num = next(iter(board.issues))

    req_path = f"walk_forward/oof_cohorts/{COHORT_ID}/oof_request.json"
    tampered = gcs.read_json(req_path)
    assert tampered is not None
    tampered["models"] = ["tampered_model"]
    gcs.put(req_path, tampered)

    code = generate_totp(FAKE_TOTP_SECRET, timestamp=clock.now().timestamp())
    board.add_external_comment(
        issue_num, _make_comment("c-1", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {code}", clock.now())
    )
    r_tampered = poller.poll_once()
    assert r_tampered.sessions_started == []
    assert len(r_tampered.skipped_invalid_requests) == 1
    assert runner.start_calls == []

    # Failed runner closes confirmation card as Done.
    gcs2 = _FakeGcsStore()
    board2 = _FakeBoardClient()
    discord2 = _FakeDiscord()
    runner2 = _FakeRunner()
    rk2, _ = _seed_oof_request(gcs2, cohort_id="active8-2027-01-fail")
    poller2, _, _ = _build_poller(
        tmp_path / "fail", gcs=gcs2, board=board2, discord=discord2, runner=runner2, clock=clock
    )
    poller2.poll_once()
    issue2 = next(iter(board2.issues))
    board2.add_external_comment(
        issue2, _make_comment("c-1", AUTHORIZED_AUTHOR_LOGIN, f"go {rk2} {code}", clock.now())
    )
    poller2.poll_once()
    runner2.active_sessions.discard("colab-sess-1")
    runner2.session_states["colab-sess-1"] = RunnerStatus(
        session_id="colab-sess-1", status="failed", detail="l4_unavailable_6h", cu_used=0.0
    )
    r_fail = poller2.poll_once()
    assert r_fail.runs_failed == [rk2]
    assert len(board2.done_issues) == 1


def test_e2e_skips_abandoned_and_ready_manifest_and_supports_direct_full_fit_request(tmp_path: Path) -> None:
    gcs = _FakeGcsStore()
    board = _FakeBoardClient()
    discord = _FakeDiscord()
    runner = _FakeRunner()
    clock = _Clock(datetime(2026, 12, 16, 15, 0, 10, tzinfo=timezone.utc))

    # 1. Abandoned OOF dispatch -> skipped.
    abandoned_cohort = "active8-2026-abandoned"
    _seed_oof_request(gcs, cohort_id=abandoned_cohort)
    gcs.put(
        f"walk_forward/oof_cohorts/{abandoned_cohort}/dispatch.json",
        {"status": "external_abandoned", "producer": "colab"},
    )

    # 2. Already-ready OOF manifest -> skipped.
    ready_cohort = "active8-2026-ready"
    _seed_oof_request(gcs, cohort_id=ready_cohort)
    gcs.put(
        f"walk_forward/oof_cohorts/{ready_cohort}/manifest.json",
        {"status": "ready", "cohort_id": ready_cohort},
    )

    # 3. Direct full_fit_request.json -> discovered and opens confirmation card.
    direct_cohort = "active8-2026-direct-ff"
    direct_payload = {
        "status": "external_requested",
        "producer": "colab",
        "cohort_id": direct_cohort,
        "release_models": ["lightgbm", "tabm"],
    }
    direct_sha = compute_request_sha256(direct_payload)
    gcs.put(
        f"walk_forward/oof_cohorts/{direct_cohort}/full_fit_request.json",
        {**direct_payload, "request_sha256": direct_sha},
    )
    expected_key = derive_run_key(direct_cohort, "full_fit", direct_sha)

    poller, _, _ = _build_poller(
        tmp_path, gcs=gcs, board=board, discord=discord, runner=runner, clock=clock
    )
    rep = poller.poll_once()
    assert rep.scanned_requests == 1
    assert rep.cards_opened == [expected_key]
    assert "--" not in expected_key
