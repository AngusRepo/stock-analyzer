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
    InvalidActionError,
    InvalidCommandFormatError,
    InvalidTotpError,
    RequestDigestMismatchError,
    RunKeyMismatchError,
    SessionNotReusableError,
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

        def run_in_existing_session(self, session_id, request, grant_obj):
            raise AssertionError("not expected")

        def poll_session(self, session_id, request):
            return RunnerStatus(session_id=session_id, status="running")

        def is_session_active(self, session_id: str) -> bool:
            return True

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

        def run_in_existing_session(self, session_id, request, grant_obj):
            raise AssertionError("not expected")

        def poll_session(self, session_id, request):
            raise AssertionError("not expected")

        def is_session_active(self, session_id: str) -> bool:
            return False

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


def test_part2_run_in_existing_session_rejects_stopped_session(tmp_path: Path) -> None:
    store = _make_store(tmp_path)
    keychain = _StaticKeychain()
    code = generate_totp(TEST_TOTP_SECRET, timestamp=BASE_TIME.timestamp())
    grant = _authorize(store, keychain, comment_body=f"go {TEST_RUN_KEY} {code}", now=BASE_TIME)

    class _ToggleRunner:
        def __init__(self) -> None:
            self.alive = True

        def start_session(self, request, grant_obj):
            return RunnerSessionResult(session_id="sess-live", status="running")

        def run_in_existing_session(self, session_id, request, grant_obj):
            return RunnerSessionResult(session_id=session_id, status="running")

        def poll_session(self, session_id, request):
            return RunnerStatus(session_id=session_id, status="running")

        def is_session_active(self, session_id: str) -> bool:
            return self.alive

    runner = _ToggleRunner()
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
    res = guard.start_session(req, grant, now=BASE_TIME)
    # While alive: reusable.
    reused = guard.run_in_existing_session(res.session_id, req, grant)
    assert reused.session_id == "sess-live"

    # Once stopped: fail-closed with SessionNotReusableError.
    runner.alive = False
    with pytest.raises(SessionNotReusableError):
        guard.run_in_existing_session(res.session_id, req, grant)

