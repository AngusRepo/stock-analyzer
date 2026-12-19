"""G-B5 authorization rejection matrix and D5 single-session enforcement tests."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import stat
from pathlib import Path

import pytest

from scripts.r33_colab.poller.auth_store import (
    AUTHORIZED_AUTHOR_LOGIN,
    AuthStateStore,
    AuthorizationAlreadyConsumedError,
    CommentEditedError,
    InvalidActionError,
    InvalidCommandFormatError,
    InvalidTotpError,
    PollerRunRecord,
    ProcessFileLock,
    RequestDigestMismatchError,
    RunKeyMismatchError,
    StaleCommentError,
    TotpReplayError,
    UnauthorizedAuthorError,
    derive_run_key,
    parse_authorization_comment,
)
from scripts.r33_colab.poller.poller import (
    ExternalRequest,
    RunnerSessionResult,
    RunnerStatus,
    SingleSessionRunnerGuard,
)
from scripts.r33_colab.poller.totp import generate_totp, time_step_for_timestamp

TEST_TOTP_SECRET = "JBSWY3DPEHPK3PXPJBSWY3DPEHPK3PXP"
TEST_COHORT_ID = "active8-2026-01-19-2026-11-27-tr60-te21"
TEST_REQ_SHA = hashlib.sha256(b"canonical-oof-request-fixture").hexdigest()
TEST_RUN_KEY = derive_run_key(TEST_COHORT_ID, "oof", TEST_REQ_SHA)
BASE_TIME = datetime(2026, 12, 16, 12, 0, 10, tzinfo=timezone.utc)  # mid-step


class _StaticKeychain:
    def __init__(self, secret: str = TEST_TOTP_SECRET) -> None:
        self.secret = secret
        self.calls: list[tuple[str, str]] = []

    def read_secret(self, service: str, account: str) -> str:
        self.calls.append((service, account))
        return self.secret


def _make_store(tmp_path: Path) -> AuthStateStore:
    return AuthStateStore(tmp_path / "poller_state.json")


def _authorize(
    store: AuthStateStore,
    keychain: _StaticKeychain,
    *,
    author_login: str = AUTHORIZED_AUTHOR_LOGIN,
    comment_body: str,
    comment_id: str = "c-1",
    expected_run_key: str = TEST_RUN_KEY,
    expected_request_sha256: str = TEST_REQ_SHA,
    actual_request_sha256: str = TEST_REQ_SHA,
    allowed_actions: tuple[str, ...] = ("go",),
    now: datetime = BASE_TIME,
):
    return store.authorize_comment(
        author_login=author_login,
        comment_body=comment_body,
        comment_id=comment_id,
        cohort_id=TEST_COHORT_ID,
        request_kind="oof",
        expected_run_key=expected_run_key,
        expected_request_sha256=expected_request_sha256,
        actual_request_sha256=actual_request_sha256,
        allowed_actions=allowed_actions,  # type: ignore[arg-type]
        keychain=keychain,
        now=now,
    )


def test_derive_run_key_is_deterministic_and_bound_to_sha_cohort_and_kind() -> None:
    k1 = derive_run_key(TEST_COHORT_ID, "oof", TEST_REQ_SHA)
    k2 = derive_run_key(TEST_COHORT_ID, "oof", TEST_REQ_SHA)
    assert k1 == k2
    assert k1 != derive_run_key(TEST_COHORT_ID, "full_fit", TEST_REQ_SHA)
    other_sha = hashlib.sha256(b"tampered-payload").hexdigest()
    assert k1 != derive_run_key(TEST_COHORT_ID, "oof", other_sha)
    assert k1 != derive_run_key("other-cohort-2027-01", "oof", TEST_REQ_SHA)


def test_parsed_command_repr_and_str_never_expose_totp() -> None:
    code = generate_totp(TEST_TOTP_SECRET, timestamp=BASE_TIME.timestamp())
    parsed = parse_authorization_comment(f"go {TEST_RUN_KEY} {code}")
    assert code not in repr(parsed)
    assert code not in str(parsed)


@pytest.mark.parametrize(
    "bad_comment",
    [
        f"go {TEST_RUN_KEY}",  # missing TOTP
        f"go {TEST_RUN_KEY} 12345",  # 5 digits
        f"go {TEST_RUN_KEY} 1234567",  # 7 digits
        f"go {TEST_RUN_KEY} abcdef",  # non-digits
        f"go {TEST_RUN_KEY} 123456 please run",  # trailing noise
        f"please go {TEST_RUN_KEY} 123456",  # leading noise
        f"go {TEST_RUN_KEY} 123456\nextra line",  # multiline noise
        f"`go {TEST_RUN_KEY} 123456`",  # markdown wrapping
        f"GO {TEST_RUN_KEY} 123456",  # uppercase command rejected
        "start " + TEST_RUN_KEY + " 123456",  # invalid verb
    ],
)
def test_gb5_rejects_malformed_or_noisy_comments(tmp_path: Path, bad_comment: str) -> None:
    store = _make_store(tmp_path)
    keychain = _StaticKeychain()
    with pytest.raises(InvalidCommandFormatError):
        _authorize(store, keychain, comment_body=bad_comment)


@pytest.mark.parametrize(
    "bad_author",
    ["other-user", "angusrepo", "ANGUSREPO", "AngusRepo ", " AngusRepo", "github-actions[bot]", ""],
)
def test_gb5_rejects_non_exact_angusrepo_author(tmp_path: Path, bad_author: str) -> None:
    store = _make_store(tmp_path)
    keychain = _StaticKeychain()
    code = generate_totp(TEST_TOTP_SECRET, timestamp=BASE_TIME.timestamp())
    with pytest.raises(UnauthorizedAuthorError):
        _authorize(store, keychain, author_login=bad_author, comment_body=f"go {TEST_RUN_KEY} {code}")
    # Must fail before touching Keychain.
    assert keychain.calls == []


def test_gb5_rejects_wrong_totp_and_expired_plus_minus_2_steps(tmp_path: Path) -> None:
    store = _make_store(tmp_path)
    keychain = _StaticKeychain()
    step = time_step_for_timestamp(BASE_TIME.timestamp())

    valid_code = generate_totp(TEST_TOTP_SECRET, step=step)
    wrong_code = f"{(int(valid_code) + 1) % 1_000_000:06d}"
    with pytest.raises(InvalidTotpError):
        _authorize(store, keychain, comment_body=f"go {TEST_RUN_KEY} {wrong_code}")

    expired_past = generate_totp(TEST_TOTP_SECRET, step=step - 2)
    with pytest.raises(InvalidTotpError):
        _authorize(store, keychain, comment_body=f"go {TEST_RUN_KEY} {expired_past}")

    expired_future = generate_totp(TEST_TOTP_SECRET, step=step + 2)
    with pytest.raises(InvalidTotpError):
        _authorize(store, keychain, comment_body=f"go {TEST_RUN_KEY} {expired_future}")


def test_gb5_rejects_run_key_mismatch_and_request_sha_tampering(tmp_path: Path) -> None:
    store = _make_store(tmp_path)
    keychain = _StaticKeychain()
    code = generate_totp(TEST_TOTP_SECRET, timestamp=BASE_TIME.timestamp())

    wrong_key = derive_run_key(TEST_COHORT_ID, "oof", hashlib.sha256(b"other").hexdigest())
    with pytest.raises(RunKeyMismatchError):
        _authorize(store, keychain, comment_body=f"go {wrong_key} {code}")

    tampered_sha = hashlib.sha256(b"tampered-gcs-payload").hexdigest()
    with pytest.raises(RequestDigestMismatchError):
        _authorize(
            store,
            keychain,
            comment_body=f"go {TEST_RUN_KEY} {code}",
            actual_request_sha256=tampered_sha,
        )


def test_gb5_rejects_action_mismatch(tmp_path: Path) -> None:
    store = _make_store(tmp_path)
    keychain = _StaticKeychain()
    code = generate_totp(TEST_TOTP_SECRET, timestamp=BASE_TIME.timestamp())
    with pytest.raises(InvalidActionError):
        _authorize(
            store,
            keychain,
            comment_body=f"resume {TEST_RUN_KEY} {code}",
            allowed_actions=("go",),
        )


def test_gb5_totp_one_time_use_cross_step_replay_and_0600_no_plaintext(tmp_path: Path) -> None:
    state_file = tmp_path / "auth_state.json"
    store = AuthStateStore(state_file)
    keychain = _StaticKeychain()
    step = time_step_for_timestamp(BASE_TIME.timestamp())

    code_t0 = generate_totp(TEST_TOTP_SECRET, step=step)
    grant = _authorize(store, keychain, comment_body=f"go {TEST_RUN_KEY} {code_t0}", now=BASE_TIME)
    assert grant.consumed is False
    assert grant.time_step == step

    # Verify atomic 0600 file permissions and zero plaintext secret/code on disk.
    mode = stat.S_IMODE(state_file.stat().st_mode)
    assert mode == 0o600
    raw_disk = state_file.read_text(encoding="utf-8")
    assert code_t0 not in raw_disk
    assert TEST_TOTP_SECRET not in raw_disk

    # 1. Immediate same-step reuse MUST fail.
    with pytest.raises(TotpReplayError):
        _authorize(store, keychain, comment_id="c-2", comment_body=f"go {TEST_RUN_KEY} {code_t0}", now=BASE_TIME)

    # 2. Cross-step replay: at t + 30s, step `step` is still inside [-1, +1] window -> MUST fail.
    t_plus_30 = BASE_TIME + timedelta(seconds=30)
    with pytest.raises(TotpReplayError):
        _authorize(
            store,
            keychain,
            comment_id="c-3",
            comment_body=f"resume {TEST_RUN_KEY} {code_t0}",
            allowed_actions=("resume",),
            now=t_plus_30,
        )

    # 3. Older-step replay: submitting step - 1 after step was already accepted -> MUST fail.
    code_prev = generate_totp(TEST_TOTP_SECRET, step=step - 1)
    with pytest.raises(TotpReplayError):
        _authorize(
            store,
            keychain,
            comment_id="c-4",
            comment_body=f"resume {TEST_RUN_KEY} {code_prev}",
            allowed_actions=("resume",),
            now=BASE_TIME,
        )

    # 4. Reload from disk (simulating launchd restart): replay STILL rejected!
    reloaded_store = AuthStateStore(state_file)
    with pytest.raises(TotpReplayError):
        _authorize(
            reloaded_store,
            keychain,
            comment_id="c-5",
            comment_body=f"resume {TEST_RUN_KEY} {code_t0}",
            allowed_actions=("resume",),
            now=t_plus_30,
        )

    # 5. Fresh next-step TOTP at t + 30s succeeds!
    code_t1 = generate_totp(TEST_TOTP_SECRET, step=step + 1)
    grant2 = _authorize(
        reloaded_store,
        keychain,
        comment_id="c-6",
        comment_body=f"resume {TEST_RUN_KEY} {code_t1}",
        allowed_actions=("resume",),
        now=t_plus_30,
    )
    assert grant2.grant_id != grant.grant_id
    assert code_t1 not in state_file.read_text(encoding="utf-8")


def test_d5_single_session_limit_and_restart_persistence(tmp_path: Path) -> None:
    state_file = tmp_path / "d5_state.json"
    store = AuthStateStore(state_file)
    keychain = _StaticKeychain()
    code = generate_totp(TEST_TOTP_SECRET, timestamp=BASE_TIME.timestamp())
    grant = _authorize(store, keychain, comment_body=f"go {TEST_RUN_KEY} {code}", now=BASE_TIME)

    class _CountingRunner:
        def __init__(self) -> None:
            self.start_calls = 0

        def start_session(self, request, grant_obj):
            self.start_calls += 1
            return RunnerSessionResult(session_id=f"sess-{self.start_calls}", status="running")

        def poll_session(self, session_id, request):
            return RunnerStatus(session_id=session_id, status="running")

    runner = _CountingRunner()
    guard = SingleSessionRunnerGuard(runner, store)
    req = ExternalRequest(
        cohort_id=TEST_COHORT_ID,
        request_kind="oof",
        request_path="walk_forward/oof_cohorts/x/oof_request.json",
        request_sha256=TEST_REQ_SHA,
        run_key=TEST_RUN_KEY,
        candidate_models=("lightgbm",),
        payload={},
    )

    first = guard.start_session(req, grant, now=BASE_TIME)
    assert first.session_id == "sess-1"
    assert runner.start_calls == 1

    # Second session request with the same grant MUST fail-closed without calling runner.
    with pytest.raises(AuthorizationAlreadyConsumedError):
        guard.start_session(req, grant, now=BASE_TIME)
    assert runner.start_calls == 1

    # Even after restarting (fresh AuthStateStore + fresh SingleSessionRunnerGuard), still rejected!
    reloaded_guard = SingleSessionRunnerGuard(runner, AuthStateStore(state_file))
    with pytest.raises(AuthorizationAlreadyConsumedError):
        reloaded_guard.start_session(req, grant, now=BASE_TIME)
    assert runner.start_calls == 1


def test_d5_no_retry_even_if_runner_start_session_crashes(tmp_path: Path) -> None:
    store = _make_store(tmp_path)
    keychain = _StaticKeychain()
    code = generate_totp(TEST_TOTP_SECRET, timestamp=BASE_TIME.timestamp())
    grant = _authorize(store, keychain, comment_body=f"go {TEST_RUN_KEY} {code}", now=BASE_TIME)

    class _CrashingRunner:
        def __init__(self) -> None:
            self.calls = 0

        def start_session(self, request, grant_obj):
            self.calls += 1
            raise RuntimeError("colab_new_failed_midway")

        def poll_session(self, session_id, request):
            raise AssertionError("not expected")

    runner = _CrashingRunner()
    guard = SingleSessionRunnerGuard(runner, store)
    req = ExternalRequest(
        cohort_id=TEST_COHORT_ID,
        request_kind="oof",
        request_path="walk_forward/oof_cohorts/x/oof_request.json",
        request_sha256=TEST_REQ_SHA,
        run_key=TEST_RUN_KEY,
        candidate_models=("lightgbm",),
        payload={},
    )

    with pytest.raises(RuntimeError, match="colab_new_failed_midway"):
        guard.start_session(req, grant, now=BASE_TIME)
    assert runner.calls == 1

    # Grant was consumed BEFORE runner call, so retry MUST fail with AuthorizationAlreadyConsumedError.
    with pytest.raises(AuthorizationAlreadyConsumedError):
        guard.start_session(req, grant, now=BASE_TIME)
    assert runner.calls == 1


def test_f2_comment_created_at_verification_and_freshness_window(tmp_path: Path) -> None:
    store = _make_store(tmp_path)
    keychain = _StaticKeychain()

    # Comment posted at BASE_TIME; poller runs 299s later (just before 5-min interval).
    code_1 = generate_totp(TEST_TOTP_SECRET, timestamp=BASE_TIME.timestamp())
    poll_time = BASE_TIME + timedelta(seconds=299)
    grant = store.authorize_comment(
        author_login=AUTHORIZED_AUTHOR_LOGIN,
        comment_body=f"go {TEST_RUN_KEY} {code_1}",
        comment_id="c-299",
        cohort_id=TEST_COHORT_ID,
        request_kind="oof",
        expected_run_key=TEST_RUN_KEY,
        expected_request_sha256=TEST_REQ_SHA,
        actual_request_sha256=TEST_REQ_SHA,
        allowed_actions=("go",),
        keychain=keychain,
        now=poll_time,
        comment_created_at=BASE_TIME.isoformat(),
        comment_updated_at=BASE_TIME.isoformat(),
        require_comment_timestamp=True,
    )
    # authorized_at stays anchored to poller verification time (aligned with #677).
    assert grant.authorized_at == poll_time.isoformat()

    # Exactly 15 minutes (900s) is accepted; 901s is rejected.
    t2 = BASE_TIME + timedelta(seconds=60)
    code_2 = generate_totp(TEST_TOTP_SECRET, timestamp=t2.timestamp())
    grant2 = store.authorize_comment(
        author_login=AUTHORIZED_AUTHOR_LOGIN,
        comment_body=f"resume {TEST_RUN_KEY} {code_2}",
        comment_id="c-900",
        cohort_id=TEST_COHORT_ID,
        request_kind="oof",
        expected_run_key=TEST_RUN_KEY,
        expected_request_sha256=TEST_REQ_SHA,
        actual_request_sha256=TEST_REQ_SHA,
        allowed_actions=("resume",),
        keychain=keychain,
        now=t2 + timedelta(seconds=900),
        comment_created_at=t2.isoformat(),
        comment_updated_at=t2.isoformat(),
        require_comment_timestamp=True,
    )
    assert grant2.authorized_at == (t2 + timedelta(seconds=900)).isoformat()

    t3 = BASE_TIME + timedelta(seconds=120)
    code_3 = generate_totp(TEST_TOTP_SECRET, timestamp=t3.timestamp())
    with pytest.raises(StaleCommentError, match="comment_expired_gt_15m"):
        store.authorize_comment(
            author_login=AUTHORIZED_AUTHOR_LOGIN,
            comment_body=f"resume {TEST_RUN_KEY} {code_3}",
            comment_id="c-901",
            cohort_id=TEST_COHORT_ID,
            request_kind="oof",
            expected_run_key=TEST_RUN_KEY,
            expected_request_sha256=TEST_REQ_SHA,
            actual_request_sha256=TEST_REQ_SHA,
            allowed_actions=("resume",),
            keychain=keychain,
            now=t3 + timedelta(seconds=901),
            comment_created_at=t3.isoformat(),
            comment_updated_at=t3.isoformat(),
            require_comment_timestamp=True,
        )

    # Missing timestamp fails closed when require_comment_timestamp=True.
    with pytest.raises(StaleCommentError, match="comment_created_at_missing"):
        store.authorize_comment(
            author_login=AUTHORIZED_AUTHOR_LOGIN,
            comment_body=f"resume {TEST_RUN_KEY} {code_3}",
            comment_id="c-missing-ts",
            cohort_id=TEST_COHORT_ID,
            request_kind="oof",
            expected_run_key=TEST_RUN_KEY,
            expected_request_sha256=TEST_REQ_SHA,
            actual_request_sha256=TEST_REQ_SHA,
            allowed_actions=("resume",),
            keychain=keychain,
            now=t3,
            comment_created_at="",
            require_comment_timestamp=True,
        )

    # Future timestamp beyond skew (>60s) fails closed.
    with pytest.raises(StaleCommentError, match="comment_timestamp_in_future"):
        store.authorize_comment(
            author_login=AUTHORIZED_AUTHOR_LOGIN,
            comment_body=f"resume {TEST_RUN_KEY} {code_3}",
            comment_id="c-future-ts",
            cohort_id=TEST_COHORT_ID,
            request_kind="oof",
            expected_run_key=TEST_RUN_KEY,
            expected_request_sha256=TEST_REQ_SHA,
            actual_request_sha256=TEST_REQ_SHA,
            allowed_actions=("resume",),
            keychain=keychain,
            now=t3,
            comment_created_at=(t3 + timedelta(seconds=120)).isoformat(),
            require_comment_timestamp=True,
        )


def test_f2_edited_comment_rejected_before_keychain(tmp_path: Path) -> None:
    store = _make_store(tmp_path)
    keychain = _StaticKeychain()
    code = generate_totp(TEST_TOTP_SECRET, timestamp=BASE_TIME.timestamp())
    with pytest.raises(CommentEditedError, match="comment_edited_rejected"):
        store.authorize_comment(
            author_login=AUTHORIZED_AUTHOR_LOGIN,
            comment_body=f"go {TEST_RUN_KEY} {code}",
            comment_id="c-edited",
            cohort_id=TEST_COHORT_ID,
            request_kind="oof",
            expected_run_key=TEST_RUN_KEY,
            expected_request_sha256=TEST_REQ_SHA,
            actual_request_sha256=TEST_REQ_SHA,
            allowed_actions=("go",),
            keychain=keychain,
            now=BASE_TIME + timedelta(seconds=10),
            comment_created_at=BASE_TIME.isoformat(),
            comment_updated_at=(BASE_TIME + timedelta(seconds=5)).isoformat(),
            require_comment_timestamp=True,
        )
    assert keychain.calls == []


def test_s1_process_file_lock_non_blocking_mutual_exclusion(tmp_path: Path) -> None:
    lock_path = tmp_path / "poller_state.json.lock"
    lock_a = ProcessFileLock(lock_path)
    lock_b = ProcessFileLock(lock_path)

    assert lock_a.acquire() is True
    try:
        mode = stat.S_IMODE(lock_path.stat().st_mode)
        assert mode == 0o600
        # Second lock holder on the same lock file fails immediately without blocking.
        assert lock_b.acquire() is False
    finally:
        lock_a.release()

    # Once released, lock_b can acquire cleanly.
    assert lock_b.acquire() is True
    lock_b.release()


def test_s2_failed_attempts_persist_and_lock_after_threshold(tmp_path: Path) -> None:
    state_file = tmp_path / "lock_state.json"
    store = AuthStateStore(state_file)
    rec = PollerRunRecord(
        run_key=TEST_RUN_KEY,
        cohort_id=TEST_COHORT_ID,
        request_kind="oof",
        request_path="walk_forward/oof_cohorts/x/oof_request.json",
        request_sha256=TEST_REQ_SHA,
        issue_number=701,
        issue_url="https://github.com/AngusRepo/stockvision-board/issues/701",
    )
    store.upsert_run(rec, now=BASE_TIME)

    for idx in range(1, 5):
        updated = store.record_failed_auth_attempt(TEST_RUN_KEY, max_attempts=5, now=BASE_TIME)
        assert updated is not None
        assert updated.failed_totp_attempts == idx
        assert updated.locked is False

    locked_rec = store.record_failed_auth_attempt(TEST_RUN_KEY, max_attempts=5, now=BASE_TIME)
    assert locked_rec is not None
    assert locked_rec.failed_totp_attempts == 5
    assert locked_rec.locked is True
    assert locked_rec.lock_reason == "failed_totp_attempts_reached_5"

    # Persists across restart.
    reloaded = AuthStateStore(state_file).get_run(TEST_RUN_KEY)
    assert reloaded is not None
    assert reloaded.locked is True
    assert reloaded.failed_totp_attempts == 5

