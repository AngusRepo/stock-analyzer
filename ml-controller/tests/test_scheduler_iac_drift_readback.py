"""Contract & fixture tests for scripts/scheduler_iac_drift_readback.py (Board #626 / #582)."""
from __future__ import annotations

import ast
import importlib.util
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = ROOT / "scripts" / "scheduler_iac_drift_readback.py"
REAL_MANIFEST_PATH = ROOT / "infra" / "gcp-scheduler-jobs.json"
REAL_SCALING_PATH = ROOT / "infra" / "gcp-runtime-scaling.json"

FAKE_HOST = "worker-secret-host.example.invalid"
FAKE_TOKEN = "FAKE-TOKEN-xyz"
FAKE_AUTH_HEADER = f"Bearer {FAKE_TOKEN}"


def _load_module():
    spec = importlib.util.spec_from_file_location("scheduler_iac_drift_readback", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _build_matching_live_jobs(
    manifest: dict[str, Any],
    scaling: dict[str, Any],
    *,
    host: str = FAKE_HOST,
    auth_header: str = FAKE_AUTH_HEADER,
) -> list[dict[str, Any]]:
    """Synthesize a Cloud Scheduler live job list that matches manifest + scaling exactly."""
    project = str(scaling.get("project_id") or "test-project-000")
    region = str(scaling.get("region") or "asia-east1")
    scaler_tz = str(scaling.get("timezone") or "Asia/Taipei")
    scaler_sa = str(scaling.get("scaler_service_account") or "scaler@test-project-000.iam.gserviceaccount.com")

    defaults = (manifest.get("governance") or {}).get("defaults") or {}
    default_state = str(defaults.get("desiredState") or "ENABLED")
    default_deadline = str(defaults.get("attemptDeadline") or "300s")
    default_retry = {
        "retryCount": 0,
        "maxRetryDuration": "0s",
        "minBackoffDuration": "5s",
        "maxBackoffDuration": "3600s",
        "maxDoublings": 5,
        **(defaults.get("retryConfig") or {}),
    }
    manifest_tz = str(manifest.get("timeZone") or "UTC")

    live_jobs: list[dict[str, Any]] = []
    for defn in manifest.get("jobs") or []:
        job_id = str(defn["id"])
        uri_path = str(defn.get("uriPath") or f"/api/admin/trigger/{defn['task']}")
        query = str(defn.get("query") or "")
        uri = f"https://{host}{uri_path}" + (f"?{query}" if query else "")
        retry = dict(default_retry)
        if defn.get("retryConfig") is not None:
            retry = {
                "retryCount": 0,
                "maxRetryDuration": "0s",
                "minBackoffDuration": "5s",
                "maxBackoffDuration": "3600s",
                "maxDoublings": 5,
                **defn["retryConfig"],
            }
        headers: dict[str, str] = {
            "Authorization": auth_header,
            "User-Agent": "Google-Cloud-Scheduler",
        }
        for key, value in (defn.get("headers") or {}).items():
            headers[str(key)] = str(value)

        live_jobs.append(
            {
                "name": f"projects/{project}/locations/{region}/jobs/{job_id}",
                "description": str(defn.get("description") or ""),
                "schedule": str(defn["schedule"]),
                "timeZone": str(defn.get("timeZone") or manifest_tz),
                "state": str(defn.get("desiredState") or default_state),
                "attemptDeadline": str(defn.get("attemptDeadline") or default_deadline),
                "retryConfig": retry,
                "httpTarget": {
                    "uri": uri,
                    "httpMethod": "POST",
                    "headers": headers,
                },
            }
        )

    for sched in scaling.get("schedules") or []:
        sched_id = str(sched["name"])
        target_job = str(sched["job"])
        live_jobs.append(
            {
                "name": f"projects/{project}/locations/{region}/jobs/{sched_id}",
                "schedule": str(sched["cron"]),
                "timeZone": scaler_tz,
                "state": "ENABLED",
                "httpTarget": {
                    "uri": f"https://{region}-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/{project}/jobs/{target_job}:run",
                    "httpMethod": "POST",
                    "oauthToken": {
                        "serviceAccountEmail": scaler_sa,
                        "scope": "https://www.googleapis.com/auth/cloud-platform",
                    },
                },
            }
        )

    return live_jobs


def _run_cli(
    tmp_path: Path,
    live_jobs: list[dict[str, Any]],
    *,
    manifest_path: Path = REAL_MANIFEST_PATH,
    scaling_path: Path = REAL_SCALING_PATH,
    expected_rc: int = 0,
) -> tuple[subprocess.CompletedProcess[str], dict[str, Any]]:
    live_file = tmp_path / "live_jobs.json"
    live_file.write_text(json.dumps(live_jobs), encoding="utf-8")
    proc = subprocess.run(
        [
            sys.executable,
            str(SCRIPT_PATH),
            "--manifest",
            str(manifest_path),
            "--scaling",
            str(scaling_path),
            "--live-json",
            str(live_file),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == expected_rc, (
        f"expected rc={expected_rc}, got rc={proc.returncode} stderr={proc.stderr}"
    )
    payload = json.loads(proc.stdout)
    return proc, payload


def test_exact_match_against_repo_manifests_reports_zero_drift(tmp_path: Path) -> None:
    manifest = json.loads(REAL_MANIFEST_PATH.read_text(encoding="utf-8"))
    scaling = json.loads(REAL_SCALING_PATH.read_text(encoding="utf-8"))
    live_jobs = _build_matching_live_jobs(manifest, scaling)

    proc, report = _run_cli(tmp_path, live_jobs, expected_rc=0)

    assert report["managed"] == len(manifest["jobs"])
    assert report["scaler"] == len(scaling["schedules"])
    assert report["live"] == len(manifest["jobs"]) + len(scaling["schedules"])
    assert report["managed_host_count"] == 1
    assert report["orphans"] == []
    assert report["missing"] == []
    assert report["retired_still_live"] == []
    assert report["parity_drift"] == {}
    assert report["header_values_checked"] is False
    combined = proc.stdout + proc.stderr
    assert "FAKE-TOKEN" not in combined
    assert FAKE_HOST not in combined


def test_extra_live_job_reported_as_orphan(tmp_path: Path) -> None:
    manifest = json.loads(REAL_MANIFEST_PATH.read_text(encoding="utf-8"))
    scaling = json.loads(REAL_SCALING_PATH.read_text(encoding="utf-8"))
    live_jobs = _build_matching_live_jobs(manifest, scaling)
    live_jobs.append(
        {
            "name": "projects/test-proj/locations/asia-east1/jobs/rogue-orphan-job",
            "schedule": "0 * * * *",
            "timeZone": "UTC",
            "state": "ENABLED",
            "httpTarget": {
                "uri": f"https://{FAKE_HOST}/api/admin/trigger/rogue",
                "httpMethod": "POST",
                "headers": {"Authorization": FAKE_AUTH_HEADER},
            },
        }
    )

    proc, report = _run_cli(tmp_path, live_jobs, expected_rc=1)

    assert report["orphans"] == ["rogue-orphan-job"]
    assert report["missing"] == []
    assert report["retired_still_live"] == []
    assert report["parity_drift"] == {}
    combined = proc.stdout + proc.stderr
    assert "FAKE-TOKEN" not in combined
    assert FAKE_HOST not in combined


def test_missing_manifest_job_reported_in_missing(tmp_path: Path) -> None:
    manifest = json.loads(REAL_MANIFEST_PATH.read_text(encoding="utf-8"))
    scaling = json.loads(REAL_SCALING_PATH.read_text(encoding="utf-8"))
    live_jobs = _build_matching_live_jobs(manifest, scaling)
    removed_id = str(manifest["jobs"][0]["id"])
    live_jobs = [job for job in live_jobs if not job["name"].endswith(f"/jobs/{removed_id}")]

    _, report = _run_cli(tmp_path, live_jobs, expected_rc=1)

    assert report["missing"] == [removed_id]
    assert report["orphans"] == []
    assert report["retired_still_live"] == []
    assert report["parity_drift"] == {}


def test_retired_delete_job_id_still_live_reported(tmp_path: Path) -> None:
    manifest = json.loads(REAL_MANIFEST_PATH.read_text(encoding="utf-8"))
    scaling = json.loads(REAL_SCALING_PATH.read_text(encoding="utf-8"))
    live_jobs = _build_matching_live_jobs(manifest, scaling)
    retired_managed_id = str(manifest["deleteJobIds"][0])
    retired_scaler_id = str(scaling["delete_schedule_ids"][0])

    for retired_id in (retired_managed_id, retired_scaler_id):
        live_jobs.append(
            {
                "name": f"projects/test-proj/locations/asia-east1/jobs/{retired_id}",
                "schedule": "0 0 * * *",
                "timeZone": "UTC",
                "state": "PAUSED",
                "httpTarget": {
                    "uri": f"https://{FAKE_HOST}/api/admin/trigger/retired",
                    "httpMethod": "POST",
                    "headers": {"Authorization": FAKE_AUTH_HEADER},
                },
            }
        )

    _, report = _run_cli(tmp_path, live_jobs, expected_rc=1)

    assert report["retired_still_live"] == sorted([retired_managed_id, retired_scaler_id])
    assert report["orphans"] == []
    assert report["missing"] == []
    assert report["parity_drift"] == {}


def test_retired_legacy_id_still_live_classified_as_retired_not_orphan(tmp_path: Path) -> None:
    manifest = json.loads(REAL_MANIFEST_PATH.read_text(encoding="utf-8"))
    scaling = json.loads(REAL_SCALING_PATH.read_text(encoding="utf-8"))
    live_jobs = _build_matching_live_jobs(manifest, scaling)
    # model-ic-tracker is declared in jobs[].legacyIds (not deleteJobIds).
    legacy_id = "model-ic-tracker"
    live_jobs.append(
        {
            "name": f"projects/test-proj/locations/asia-east1/jobs/{legacy_id}",
            "schedule": "30 11 * * 5",
            "timeZone": "UTC",
            "state": "PAUSED",
            "httpTarget": {
                "uri": f"https://{FAKE_HOST}/api/admin/trigger/model-ic-tracker",
                "httpMethod": "POST",
                "headers": {"Authorization": FAKE_AUTH_HEADER},
            },
        }
    )

    proc, report = _run_cli(tmp_path, live_jobs, expected_rc=1)

    assert report["retired_still_live"] == [legacy_id]
    assert report["orphans"] == []
    assert report["missing"] == []
    assert report["parity_drift"] == {}
    combined = proc.stdout + proc.stderr
    assert "FAKE-TOKEN" not in combined
    assert FAKE_HOST not in combined


@pytest.mark.parametrize(
    ("mutation_name", "expected_field"),
    [
        ("schedule", "schedule"),
        ("state", "state"),
        ("description", "description"),
        ("attemptDeadline", "attemptDeadline"),
        ("retryConfig", "retryConfig"),
        ("uri_path", "uri_path"),
        ("uri_query", "uri_query"),
        ("timeZone", "timeZone"),
        ("httpMethod", "httpMethod"),
        ("headers", "headers"),
        ("body", "httpTarget.body"),
        ("oauthToken", "httpTarget.oauthToken"),
        ("oidcToken", "httpTarget.oidcToken"),
    ],
)
def test_per_field_parity_drift_detected_without_leaking_secrets(
    tmp_path: Path,
    mutation_name: str,
    expected_field: str,
) -> None:
    manifest = json.loads(REAL_MANIFEST_PATH.read_text(encoding="utf-8"))
    scaling = json.loads(REAL_SCALING_PATH.read_text(encoding="utf-8"))
    live_jobs = _build_matching_live_jobs(manifest, scaling)
    target_id = "hmm-maintenance"
    target = next(job for job in live_jobs if job["name"].endswith(f"/jobs/{target_id}"))

    if mutation_name == "schedule":
        target["schedule"] = "5 6,12 * * *"
    elif mutation_name == "state":
        target["state"] = "PAUSED"
    elif mutation_name == "description":
        target["description"] = "drifted description"
    elif mutation_name == "attemptDeadline":
        target["attemptDeadline"] = "180s"
    elif mutation_name == "retryConfig":
        target["retryConfig"] = {**target["retryConfig"], "retryCount": 3}
    elif mutation_name == "uri_path":
        target["httpTarget"]["uri"] = f"https://{FAKE_HOST}/api/admin/trigger/wrong-task?sync=1"
    elif mutation_name == "uri_query":
        target["httpTarget"]["uri"] = f"https://{FAKE_HOST}/api/admin/trigger/hmm-maintenance?sync=0"
    elif mutation_name == "timeZone":
        target["timeZone"] = "Asia/Taipei"
    elif mutation_name == "httpMethod":
        target["httpTarget"]["httpMethod"] = "GET"
    elif mutation_name == "headers":
        target["httpTarget"]["headers"]["X-Unexpected-Header"] = "secret-val"
    elif mutation_name == "body":
        target["httpTarget"]["body"] = "c2VjcmV0LWJvZHk="
    elif mutation_name == "oauthToken":
        target["httpTarget"]["oauthToken"] = {"serviceAccountEmail": "unexpected@example.iam.gserviceaccount.com"}
    elif mutation_name == "oidcToken":
        target["httpTarget"]["oidcToken"] = {"serviceAccountEmail": "unexpected@example.iam.gserviceaccount.com"}

    proc, report = _run_cli(tmp_path, live_jobs, expected_rc=1)

    assert target_id in report["parity_drift"]
    assert expected_field in report["parity_drift"][target_id]
    assert report["orphans"] == []
    assert report["missing"] == []
    assert report["retired_still_live"] == []

    combined = proc.stdout + proc.stderr
    assert "FAKE-TOKEN" not in combined
    assert FAKE_HOST not in combined
    assert "secret-val" not in combined
    assert "c2VjcmV0LWJvZHk=" not in combined


def test_multiple_managed_hosts_reported_as_drift_without_leaking_hosts(tmp_path: Path) -> None:
    manifest = json.loads(REAL_MANIFEST_PATH.read_text(encoding="utf-8"))
    scaling = json.loads(REAL_SCALING_PATH.read_text(encoding="utf-8"))
    live_jobs = _build_matching_live_jobs(manifest, scaling)
    second_host = "rogue-worker-host.example.invalid"
    target = next(job for job in live_jobs if job["name"].endswith("/jobs/hmm-maintenance"))
    target["httpTarget"]["uri"] = f"https://{second_host}/api/admin/trigger/hmm-maintenance?sync=1"

    proc, report = _run_cli(tmp_path, live_jobs, expected_rc=1)

    assert report["managed_host_count"] == 2
    assert report["orphans"] == []
    assert report["missing"] == []
    assert report["retired_still_live"] == []
    assert report["parity_drift"] == {}
    combined = proc.stdout + proc.stderr
    assert "FAKE-TOKEN" not in combined
    assert FAKE_HOST not in combined
    assert second_host not in combined


def test_scaler_schedule_parity_drift_detected(tmp_path: Path) -> None:
    manifest = json.loads(REAL_MANIFEST_PATH.read_text(encoding="utf-8"))
    scaling = json.loads(REAL_SCALING_PATH.read_text(encoding="utf-8"))
    live_jobs = _build_matching_live_jobs(manifest, scaling)
    scaler_id = str(scaling["schedules"][0]["name"])
    target = next(job for job in live_jobs if job["name"].endswith(f"/jobs/{scaler_id}"))
    target["schedule"] = "59 23 * * 1-5"

    proc, report = _run_cli(tmp_path, live_jobs, expected_rc=1)

    assert report["parity_drift"] == {scaler_id: ["schedule"]}
    combined = proc.stdout + proc.stderr
    assert "FAKE-TOKEN" not in combined
    assert FAKE_HOST not in combined


def test_live_gcloud_mode_uses_list_only_in_memory_and_redacts_errors(monkeypatch, capsys) -> None:
    mod = _load_module()
    manifest = json.loads(REAL_MANIFEST_PATH.read_text(encoding="utf-8"))
    scaling = json.loads(REAL_SCALING_PATH.read_text(encoding="utf-8"))
    live_jobs = _build_matching_live_jobs(manifest, scaling)
    seen_cmds: list[list[str]] = []

    def _fake_run(cmd, **kwargs):
        seen_cmds.append(list(cmd))
        assert kwargs.get("capture_output") is True
        assert kwargs.get("text") is True
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(live_jobs), stderr="")

    monkeypatch.setattr(mod.subprocess, "run", _fake_run)
    rc = mod.main(
        [
            "--manifest",
            str(REAL_MANIFEST_PATH),
            "--scaling",
            str(REAL_SCALING_PATH),
            "--live-gcloud",
        ]
    )
    captured = capsys.readouterr()
    assert rc == 0
    assert seen_cmds == [
        [
            "gcloud",
            "scheduler",
            "jobs",
            "list",
            f"--location={scaling['region']}",
            "--format=json",
            f"--project={scaling['project_id']}",
        ]
    ]
    report = json.loads(captured.out)
    assert report["managed_host_count"] == 1
    assert report["orphans"] == []
    assert report["missing"] == []
    assert report["parity_drift"] == {}
    assert "FAKE-TOKEN" not in (captured.out + captured.err)
    assert FAKE_HOST not in (captured.out + captured.err)

    # Explicit --project overrides scaling manifest project_id.
    seen_cmds.clear()
    rc_override = mod.main(
        [
            "--manifest",
            str(REAL_MANIFEST_PATH),
            "--scaling",
            str(REAL_SCALING_PATH),
            "--live-gcloud",
            "--project",
            "custom-override-proj",
        ]
    )
    captured_override = capsys.readouterr()
    assert rc_override == 0
    assert seen_cmds == [
        [
            "gcloud",
            "scheduler",
            "jobs",
            "list",
            f"--location={scaling['region']}",
            "--format=json",
            "--project=custom-override-proj",
        ]
    ]
    assert "FAKE-TOKEN" not in (captured_override.out + captured_override.err)
    assert FAKE_HOST not in (captured_override.out + captured_override.err)

    # Drift in --live-gcloud returns exit code 1 while still printing JSON.
    drifted_live = list(live_jobs) + [
        {
            "name": "projects/test-proj/locations/asia-east1/jobs/gcloud-orphan",
            "schedule": "0 * * * *",
            "timeZone": "UTC",
            "state": "ENABLED",
            "httpTarget": {
                "uri": f"https://{FAKE_HOST}/api/admin/trigger/orphan",
                "httpMethod": "POST",
                "headers": {"Authorization": FAKE_AUTH_HEADER},
            },
        }
    ]

    def _drifted_run(cmd, **kwargs):
        return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(drifted_live), stderr="")

    monkeypatch.setattr(mod.subprocess, "run", _drifted_run)
    rc_drift = mod.main(
        [
            "--manifest",
            str(REAL_MANIFEST_PATH),
            "--scaling",
            str(REAL_SCALING_PATH),
            "--live-gcloud",
        ]
    )
    captured_drift = capsys.readouterr()
    assert rc_drift == 1
    assert json.loads(captured_drift.out)["orphans"] == ["gcloud-orphan"]
    assert "FAKE-TOKEN" not in (captured_drift.out + captured_drift.err)
    assert FAKE_HOST not in (captured_drift.out + captured_drift.err)

    # Error path must never echo raw gcloud stderr/stdout (which might carry tokens or hosts).
    def _failing_run(cmd, **kwargs):
        return subprocess.CompletedProcess(
            cmd,
            1,
            stdout=f"https://{FAKE_HOST} {FAKE_AUTH_HEADER}",
            stderr=f"ERROR: https://{FAKE_HOST} {FAKE_AUTH_HEADER}",
        )

    monkeypatch.setattr(mod.subprocess, "run", _failing_run)
    rc_err = mod.main(
        [
            "--manifest",
            str(REAL_MANIFEST_PATH),
            "--scaling",
            str(REAL_SCALING_PATH),
            "--live-gcloud",
        ]
    )
    captured_err = capsys.readouterr()
    assert rc_err == 2
    assert "FAKE-TOKEN" not in (captured_err.out + captured_err.err)
    assert FAKE_HOST not in (captured_err.out + captured_err.err)


def test_static_guardrails_gcloud_list_only_and_no_file_writes() -> None:
    source = SCRIPT_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(SCRIPT_PATH))

    # 1. No open(..., 'w'/'a'/'x'/'+' ) and no Path.write_text / Path.write_bytes anywhere in AST.
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name) and node.func.id == "open":
                raise AssertionError(f"open() is forbidden in read-only readback tool (line {node.lineno})")
            if isinstance(node.func, ast.Attribute) and node.func.attr in {
                "write_text",
                "write_bytes",
                "open",
                "NamedTemporaryFile",
                "mkstemp",
            }:
                raise AssertionError(
                    f"file write/temp helper {node.func.attr}() is forbidden (line {node.lineno})"
                )

    assert not re.search(r"""open\s*\([^)]*['"][wax+][^'"]*['"]""", source)

    # 2. Only gcloud subcommand allowed is ("scheduler", "jobs", "list").
    mod = _load_module()
    assert mod.GCLOUD_ALLOWED_SUBCOMMAND == ("scheduler", "jobs", "list")

    subprocess_calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "subprocess"
    ]
    assert len(subprocess_calls) == 1, "expected exactly one subprocess invocation (gcloud scheduler jobs list)"
    assert subprocess_calls[0].func.attr == "run"

    # Source/AST check: no os.system/os.popen, and any string literal invoking `gcloud <...>`
    # only uses `scheduler jobs list`.
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if isinstance(node.func.value, ast.Name) and node.func.value.id == "os" and node.func.attr in {
                "system",
                "popen",
            }:
                raise AssertionError(f"os.{node.func.attr} is forbidden (line {node.lineno})")

    # Verify the exact command list literal passed to subprocess.run uses GCLOUD_ALLOWED_SUBCOMMAND.
    gcloud_lists = []
    for node in ast.walk(tree):
        if isinstance(node, ast.List):
            str_elts = [
                elt.value
                for elt in node.elts
                if isinstance(elt, ast.Constant) and isinstance(elt.value, str)
            ]
            if "gcloud" in str_elts:
                gcloud_lists.append(node)
                forbidden_verbs = {"create", "update", "delete", "pause", "resume", "run", "access"}
                assert forbidden_verbs.isdisjoint(str_elts), f"forbidden gcloud verb in {str_elts}"
                starred_names = [
                    elt.value.id
                    for elt in node.elts
                    if isinstance(elt, ast.Starred) and isinstance(elt.value, ast.Name)
                ]
                assert starred_names == ["GCLOUD_ALLOWED_SUBCOMMAND"]
    assert len(gcloud_lists) == 1

    # Also check every non-docstring string literal for `gcloud <subcmd>` patterns.
    docstring_nodes = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            if (
                node.body
                and isinstance(node.body[0], ast.Expr)
                and isinstance(node.body[0].value, ast.Constant)
                and isinstance(node.body[0].value.value, str)
            ):
                docstring_nodes.add(node.body[0].value)
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and node not in docstring_nodes:
            for match in re.finditer(r"gcloud\s+([a-z-]+(?:\s+[a-z-]+){0,3})", node.value):
                subcmd = " ".join(match.group(1).split()[:3])
                assert subcmd == "scheduler jobs list", f"forbidden gcloud subcommand found: {match.group(0)!r}"


def test_malformed_live_json_does_not_leak_token_or_host(tmp_path: Path) -> None:
    bad_file = tmp_path / "bad_live.json"
    bad_file.write_text(f'{{"uri": "https://{FAKE_HOST}", "auth": "{FAKE_AUTH_HEADER}"', encoding="utf-8")

    proc = subprocess.run(
        [
            sys.executable,
            str(SCRIPT_PATH),
            "--manifest",
            str(REAL_MANIFEST_PATH),
            "--scaling",
            str(REAL_SCALING_PATH),
            "--live-json",
            str(bad_file),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 2
    combined = proc.stdout + proc.stderr
    assert "FAKE-TOKEN" not in combined
    assert FAKE_HOST not in combined


def test_unexpected_urlsplit_nfkc_error_redacts_host_and_exits_2(tmp_path: Path) -> None:
    manifest = json.loads(REAL_MANIFEST_PATH.read_text(encoding="utf-8"))
    scaling = json.loads(REAL_SCALING_PATH.read_text(encoding="utf-8"))
    live_jobs = _build_matching_live_jobs(manifest, scaling)
    # \u2100 (℀) NFKC-normalizes to "a/c", triggering urlsplit ValueError whose
    # raw message contains the netloc host string.
    nfkc_host = "secret-nfkc-host\u2100.example.invalid"
    target = next(job for job in live_jobs if job["name"].endswith("/jobs/hmm-maintenance"))
    target["httpTarget"]["uri"] = f"https://{nfkc_host}/api/admin/trigger/hmm-maintenance?sync=1"

    live_file = tmp_path / "nfkc_live.json"
    live_file.write_text(json.dumps(live_jobs), encoding="utf-8")
    proc = subprocess.run(
        [
            sys.executable,
            str(SCRIPT_PATH),
            "--manifest",
            str(REAL_MANIFEST_PATH),
            "--scaling",
            str(REAL_SCALING_PATH),
            "--live-json",
            str(live_file),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 2
    assert "ValueError" in proc.stderr
    combined = proc.stdout + proc.stderr
    assert "secret-nfkc-host" not in combined
    assert "FAKE-TOKEN" not in combined
    assert FAKE_HOST not in combined
