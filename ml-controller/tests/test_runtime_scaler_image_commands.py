"""Scaler job scripts may only call commands the cloud-sdk image is known to ship.

The floating cloud-sdk:slim tag dropped the system python3 in 592.0.0
(2026-11-03), and the monthly ml-controller scaler jobs exited 127 on
2026-11-07 and 2026-12-05. Each scaler script is rendered from
scripts/sync_gcp_runtime_scalers.ps1 exactly as the sync does, then run with a
PATH that holds only bash, base64, date and a gcloud stub: a bare python3 call
fails here the same way it failed in the job.
"""
import base64
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SYNC = (ROOT / "scripts" / "sync_gcp_runtime_scalers.ps1").read_text(encoding="utf-8")
MANIFEST = json.loads((ROOT / "infra" / "gcp-runtime-scaling.json").read_text(encoding="utf-8"))
JOB_COMMAND = 'echo "$SCALER_SCRIPT_B64" | base64 -d | bash'
# External commands the scaler scripts may call (bash builtins aside).
IMAGE_COMMANDS = {"bash", "base64", "date", "gcloud"}

pytestmark = pytest.mark.skipif(os.name == "nt", reason="scaler jobs run bash on Linux")


def _here_strings() -> dict[str, str]:
    blocks = re.findall(r"@'\n(.*?)\n'@", SYNC.replace("\r\n", "\n"), flags=re.S)
    by_role = {}
    for block in blocks:
        if "holidaySchedule" in block:
            by_role["twse"] = block
        elif "__DESIRED__" in block:
            by_role["first_saturday"] = block
        elif "__TARGETS__" in block:
            by_role["script"] = block
    assert set(by_role) == {"twse", "first_saturday", "script"}
    return by_role


def render(job: dict) -> str:
    """Mirror New-ScalerScript in sync_gcp_runtime_scalers.ps1."""
    blocks = _here_strings()
    desired = int(job["desired_min"])
    gate = job["calendar_gate"]
    if gate == "twse_fail_open_min_1":
        calendar = blocks["twse"]
    elif gate == "first_saturday_only":
        calendar = blocks["first_saturday"].replace("__DESIRED__", str(desired))
    else:
        calendar = f"desired={desired}"
    targets = []
    for service in job["services"]:
        policy = MANIFEST["service_policies"][service]
        targets.append(f"{service}:{int(policy['max'])}:{policy['cpu_allocation']}")
    policy_b64 = base64.b64encode((ROOT / "scripts" / "runtime_min_policy.py").read_bytes()).decode()
    script = (
        blocks["script"]
        .replace("__MIN_POLICY__", policy_b64)
        .replace("__CALENDAR__", calendar)
        .replace("__TARGETS__", " ".join(targets))
        .replace("__PROJECT__", MANIFEST["project_id"])
        .replace("__REGION__", MANIFEST["region"])
    )
    return script.replace("\r\n", "\n").replace("\r", "\n")


GCLOUD_STUB = r'''#!__PY__
import json, os, sys
args = sys.argv[1:]
state_path = os.environ["SCALER_STATE"]
state = json.load(open(state_path))
with open(os.environ["GCLOUD_LOG"], "a") as log:
    log.write(" ".join(args) + "\n")
if args[:1] == ["info"]:
    assert args[1:] == ["--format=value(basic.python_location)"], args
    print(os.environ.get("FAKE_PY_LOCATION", ""))
elif args[:3] == ["run", "services", "describe"]:
    service = args[3]
    print(json.dumps({
        "metadata": {"annotations": {"run.googleapis.com/minScale": str(state.get(service, 0))}},
        "spec": {"template": {"metadata": {"annotations": {}}, "spec": {"containers": [{"image": "img"}]}}},
        "status": {"latestReadyRevisionName": service + "-001",
                   "traffic": [{"revisionName": service + "-001", "percent": 100}]},
    }))
elif args[:3] == ["run", "revisions", "list"]:
    service = next(a.split("=", 1)[1] for a in args if a.startswith("--service="))
    print(json.dumps([{"metadata": {"name": service + "-001", "annotations": {}}}]))
elif args[:3] == ["run", "services", "update"]:
    service = args[3]
    state[service] = int(next(a.split("=", 1)[1] for a in args if a.startswith("--min=")))
    json.dump(state, open(state_path, "w"))
else:
    sys.exit(2)
'''


@pytest.fixture
def image_path(tmp_path: Path) -> Path:
    """A PATH with only the external commands the scaler image is relied on for."""
    bindir = tmp_path / "bin"
    bindir.mkdir()
    for name in ("bash", "base64"):
        (bindir / name).symlink_to(shutil.which(name))
    (bindir / "date").write_text('#!/bin/sh\nprintf "%s\\n" "$FAKE_DAY"\n')
    (bindir / "gcloud").write_text(GCLOUD_STUB.replace("__PY__", sys.executable))
    # Stands in for the SDK's bundled interpreter; it lives outside PATH.
    sdk_python = tmp_path / "sdk" / "python3"
    sdk_python.parent.mkdir()
    sdk_python.write_text(f'#!/bin/sh\necho "$*" >> "$PY_LOG"\nexec "{sys.executable}" "$@"\n')
    for f in (bindir / "date", bindir / "gcloud", sdk_python):
        f.chmod(0o755)
    assert {p.name for p in bindir.iterdir()} == IMAGE_COMMANDS
    return bindir


def run_job(job_or_name: str | dict, image_path: Path, tmp_path: Path, *, day: str = "06", py_location=None):
    state = tmp_path / "state.json"
    state.write_text(json.dumps({"ml-controller": 0, "shioaji-proxy": 0}))
    for log in ("gcloud.log", "py.log"):
        (tmp_path / log).write_text("")
    job = MANIFEST["scaler_jobs"][job_or_name] if isinstance(job_or_name, str) else job_or_name
    script = render(job)
    env = {
        "PATH": str(image_path),
        "SCALER_SCRIPT_B64": base64.b64encode(script.encode()).decode(),
        "SCALER_STATE": str(state),
        "GCLOUD_LOG": str(tmp_path / "gcloud.log"),
        "PY_LOG": str(tmp_path / "py.log"),
        "FAKE_DAY": day,
        "FAKE_PY_LOCATION": str(tmp_path / "sdk" / "python3") if py_location is None else py_location,
        # The TWSE calendar fetch must fail fast and offline (fail-open path).
        "https_proxy": "http://127.0.0.1:9",
        "HTTPS_PROXY": "http://127.0.0.1:9",
    }
    proc = subprocess.run(["/bin/bash", "-c", JOB_COMMAND], env=env, capture_output=True, text=True, timeout=60)
    py_calls = [line for line in (tmp_path / "py.log").read_text().splitlines() if line]
    gcloud_calls = (tmp_path / "gcloud.log").read_text().splitlines()
    return proc, json.loads(state.read_text()), py_calls, gcloud_calls


def test_sandbox_reproduces_missing_python3(image_path: Path) -> None:
    proc = subprocess.run(["/bin/bash", "-c", "python3 -c 1"], env={"PATH": str(image_path)}, capture_output=True)
    assert proc.returncode == 127


@pytest.mark.parametrize("job_name", sorted(MANIFEST["scaler_jobs"]))
def test_every_scaler_job_runs_without_system_python3(job_name: str, image_path: Path, tmp_path: Path) -> None:
    job = MANIFEST["scaler_jobs"][job_name]
    script = render(job)
    assert not re.search(r"(^|[\s;|&(\"'])python3?(\s|$)", script, flags=re.M), "scaler script calls python from PATH"

    proc, state, py_calls, gcloud_calls = run_job(job_name, image_path, tmp_path)

    assert proc.returncode == 0, proc.stderr
    assert gcloud_calls[0] == "info --format=value(basic.python_location)"
    desired = job["desired_min"]
    if job["calendar_gate"] == "twse_fail_open_min_1":
        # Offline calendar is unknown, so the gate fails open to min=1; the fetch
        # itself must run on the gcloud interpreter, not silently on a missing python3.
        assert "TWSE calendar unavailable; fail-open min=1" in proc.stderr
        assert len(py_calls) == 1 + len(job["services"])
        desired = 1
    else:
        assert len(py_calls) == len(job["services"])
    for service in job["services"]:
        assert state[service] == desired
        assert f"run services update {service} " in "\n".join(gcloud_calls)
    verified = [json.loads(line) for line in proc.stdout.splitlines() if line.startswith("{")]
    assert [row["service"] for row in verified] == job["services"]
    assert all(row["status"] == "verified" and row["service_min"] == desired for row in verified)


@pytest.mark.parametrize("desired_min", [1, 0])
def test_first_saturday_gate_skips_outside_first_week(desired_min: int, image_path: Path, tmp_path: Path) -> None:
    synthetic_job = {
        "services": ["ml-controller"],
        "desired_min": desired_min,
        "calendar_gate": "first_saturday_only",
    }
    proc, state, py_calls, gcloud_calls = run_job(synthetic_job, image_path, tmp_path, day="12")
    assert proc.returncode == 0, proc.stderr
    assert "not first Saturday in Asia/Taipei; no scaling mutation" in proc.stdout
    assert py_calls == []
    assert not any(call.startswith("run services update") for call in gcloud_calls)


def test_missing_gcloud_interpreter_fails_before_any_mutation(image_path: Path, tmp_path: Path) -> None:
    proc, state, py_calls, gcloud_calls = run_job("ml-controller-min-1", image_path, tmp_path, py_location="")
    assert proc.returncode == 1
    assert "gcloud interpreter unavailable" in proc.stderr
    assert gcloud_calls == ["info --format=value(basic.python_location)"]
    assert state["ml-controller"] == 0
