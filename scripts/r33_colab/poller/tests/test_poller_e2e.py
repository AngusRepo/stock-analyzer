"""End-to-end state-machine tests for ColabPoller (OOF, resume, Part 2 full-fit, zero-leakage)."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import logging
from pathlib import Path
from typing import Any, Sequence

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

    def send_message(self, content: str) -> None:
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
        self.reuse_calls: list[tuple[str, str]] = []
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

    def run_in_existing_session(self, session_id: str, request: ExternalRequest, grant) -> RunnerSessionResult:
        self.reuse_calls.append((session_id, request.run_key))
        self.session_states[session_id] = RunnerStatus(
            session_id=session_id,
            status="running",
            detail="full_fit_attached",
            cu_used=35.0,
        )
        return RunnerSessionResult(
            session_id=session_id,
            status="running",
            detail="full_fit_attached",
            cu_used=35.0,
        )

    def poll_session(self, session_id: str, request: ExternalRequest) -> RunnerStatus:
        return self.session_states[session_id]

    def is_session_active(self, session_id: str) -> bool:
        return session_id in self.active_sessions


class _Clock:
    def __init__(self, start: datetime) -> None:
        self.current = start

    def now(self) -> datetime:
        return self.current

    def advance(self, seconds: int) -> None:
        self.current = self.current + timedelta(seconds=seconds)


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

    # Tick 2: invalid authorization attempts are all rejected; runner is NEVER invoked.
    valid_code = generate_totp(FAKE_TOTP_SECRET, timestamp=clock.now().timestamp())
    wrong_code = f"{(int(valid_code) + 7) % 1_000_000:06d}"
    board.add_external_comment(issue_num, IssueComment("c-1", "attacker", f"go {run_key} {valid_code}"))
    board.add_external_comment(issue_num, IssueComment("c-2", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key}"))
    board.add_external_comment(issue_num, IssueComment("c-3", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {wrong_code}"))
    board.add_external_comment(issue_num, IssueComment("c-4", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {valid_code} extra"))
    board.add_external_comment(issue_num, IssueComment("c-5", AUTHORIZED_AUTHOR_LOGIN, f"go wrong-key-1234 {valid_code}"))

    r2 = poller.poll_once()
    assert len(r2.rejected_authorizations) == 5
    assert runner.start_calls == []

    # Tick 3: valid Wei comment starts exactly 1 session and writes external_heartbeat.json.
    board.add_external_comment(issue_num, IssueComment("c-6", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {valid_code}"))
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


def test_e2e_interruption_requires_fresh_resume_totp_for_second_session(tmp_path: Path) -> None:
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

    code_1 = generate_totp(FAKE_TOTP_SECRET, timestamp=clock.now().timestamp())
    board.add_external_comment(issue_num, IssueComment("c-1", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {code_1}"))
    poller.poll_once()
    assert len(runner.start_calls) == 1

    # Session interrupts mid-run (D5: NO automatic retry, card NOT closed).
    runner.active_sessions.discard("colab-sess-1")
    runner.session_states["colab-sess-1"] = RunnerStatus(
        session_id="colab-sess-1",
        status="interrupted",
        cu_used=12.4,
        detail="vm_preempted_at_w3",
    )
    r_int = poller.poll_once()
    assert r_int.runs_interrupted == [run_key]
    assert board.done_issues == []
    assert len(runner.start_calls) == 1

    # Advance 30s to next TOTP step.
    clock.advance(30)
    code_2 = generate_totp(FAKE_TOTP_SECRET, timestamp=clock.now().timestamp())

    # 1. Replaying code_1 with `resume` MUST fail.
    board.add_external_comment(issue_num, IssueComment("c-2", AUTHORIZED_AUTHOR_LOGIN, f"resume {run_key} {code_1}"))
    # 2. Using `go` instead of `resume` after interruption MUST fail.
    board.add_external_comment(issue_num, IssueComment("c-3", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {code_2}"))
    r_bad = poller.poll_once()
    assert len(r_bad.rejected_authorizations) == 2
    assert len(runner.start_calls) == 1

    # 3. Valid `resume <run_key> <code_2>` starts session #2.
    board.add_external_comment(issue_num, IssueComment("c-4", AUTHORIZED_AUTHOR_LOGIN, f"resume {run_key} {code_2}"))
    r_resumed = poller.poll_once()
    assert r_resumed.sessions_started == [run_key]
    assert len(runner.start_calls) == 2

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


def test_e2e_part2_full_fit_reuses_live_oof_session_without_new_session(tmp_path: Path) -> None:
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
    issue_num = next(iter(board.issues))

    code_1 = generate_totp(FAKE_TOTP_SECRET, timestamp=clock.now().timestamp())
    board.add_external_comment(issue_num, IssueComment("c-1", AUTHORIZED_AUTHOR_LOGIN, f"go {oof_key} {code_1}"))
    poller.poll_once()
    assert len(runner.start_calls) == 1

    # OOF completes while keeping Colab VM session alive for Part 2 handoff (SPEC §2.2).
    runner.session_states["colab-sess-1"] = RunnerStatus(session_id="colab-sess-1", status="completed", cu_used=30.0)
    poller.poll_once()
    assert "colab-sess-1" in runner.active_sessions

    # Part 2 full-fit request arrives while OOF session is still active -> reuses same session (0 new sessions!).
    ff_key, _ = _seed_full_fit_request(gcs)
    r_ff = poller.poll_once()
    assert r_ff.sessions_reused == [ff_key]
    assert r_ff.sessions_started == []
    assert len(runner.start_calls) == 1
    assert runner.reuse_calls == [("colab-sess-1", ff_key)]

    _assert_zero_leakage(
        logs=logs,
        board=board,
        discord=discord,
        state_path=state_path,
        forbidden_values=(FAKE_BUCKET_NAME, FAKE_TOTP_SECRET, code_1),
    )


def test_e2e_part2_full_fit_after_stopped_oof_session_requires_resume_totp(tmp_path: Path) -> None:
    gcs = _FakeGcsStore()
    board = _FakeBoardClient()
    discord = _FakeDiscord()
    runner = _FakeRunner()
    clock = _Clock(datetime(2026, 12, 16, 13, 0, 10, tzinfo=timezone.utc))

    oof_key, _ = _seed_oof_request(gcs)
    poller, logs, state_path = _build_poller(
        tmp_path, gcs=gcs, board=board, discord=discord, runner=runner, clock=clock
    )
    poller.poll_once()
    oof_issue = next(iter(board.issues))

    code_1 = generate_totp(FAKE_TOTP_SECRET, timestamp=clock.now().timestamp())
    board.add_external_comment(oof_issue, IssueComment("c-1", AUTHORIZED_AUTHOR_LOGIN, f"go {oof_key} {code_1}"))
    poller.poll_once()

    # OOF finishes and VM stops.
    runner.active_sessions.discard("colab-sess-1")
    runner.session_states["colab-sess-1"] = RunnerStatus(session_id="colab-sess-1", status="completed", cu_used=31.0)
    poller.poll_once()

    # Now Part 2 full-fit request arrives -> must open card requiring `resume` + fresh TOTP.
    ff_key, _ = _seed_full_fit_request(gcs)
    r_open = poller.poll_once()
    assert r_open.sessions_reused == []
    assert r_open.cards_opened == [ff_key]
    assert len(runner.start_calls) == 1

    ff_issue = max(board.issues)
    clock.advance(30)
    code_2 = generate_totp(FAKE_TOTP_SECRET, timestamp=clock.now().timestamp())

    # `go` is rejected because OOF session already stopped (SPEC §2.2 requires `resume`).
    board.add_external_comment(ff_issue, IssueComment("c-ff-1", AUTHORIZED_AUTHOR_LOGIN, f"go {ff_key} {code_2}"))
    r_rej = poller.poll_once()
    assert len(r_rej.rejected_authorizations) == 1
    assert len(runner.start_calls) == 1

    # Valid `resume <ff_key> <code_2>` starts the full-fit session.
    board.add_external_comment(ff_issue, IssueComment("c-ff-2", AUTHORIZED_AUTHOR_LOGIN, f"resume {ff_key} {code_2}"))
    r_start = poller.poll_once()
    assert r_start.sessions_started == [ff_key]
    assert len(runner.start_calls) == 2

    _assert_zero_leakage(
        logs=logs,
        board=board,
        discord=discord,
        state_path=state_path,
        forbidden_values=(FAKE_BUCKET_NAME, FAKE_TOTP_SECRET, code_1, code_2),
    )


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
    board.add_external_comment(issue_num, IssueComment("c-1", AUTHORIZED_AUTHOR_LOGIN, f"go {run_key} {code}"))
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
    board2.add_external_comment(issue2, IssueComment("c-1", AUTHORIZED_AUTHOR_LOGIN, f"go {rk2} {code}"))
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

