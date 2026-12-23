"""Contract tests for the controller Dockerfile Node/npm major-version guard (board#62)."""
from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
DOCKERFILE_PATH = REPO_ROOT / "Dockerfile"


def _dockerfile_instructions(text: str) -> list[str]:
    instructions: list[str] = []
    current = ""
    for line in text.splitlines():
        stripped = line.strip()
        if not current and (not stripped or stripped.startswith("#")):
            continue
        if stripped.endswith("\\"):
            current += stripped[:-1] + " "
            continue
        instructions.append(" ".join((current + stripped).split()))
        current = ""
    assert not current, "unterminated Dockerfile line continuation"
    return instructions


def _find_apt_node_layer(instructions: list[str]) -> tuple[int, str]:
    matches = [
        (idx, inst)
        for idx, inst in enumerate(instructions)
        if inst.startswith("RUN ") and "apt-get install" in inst and "nodejs" in inst
    ]
    assert len(matches) == 1, f"expected exactly one apt-get nodejs RUN layer, got {len(matches)}"
    return matches[0]


def test_dockerfile_node_major_arg_default_is_20_before_apt_layer() -> None:
    instructions = _dockerfile_instructions(DOCKERFILE_PATH.read_text(encoding="utf-8"))
    apt_idx, _ = _find_apt_node_layer(instructions)

    arg_matches = [
        (idx, m.group(1))
        for idx, inst in enumerate(instructions)
        if (m := re.fullmatch(r"ARG NODE_MAJOR=(\d+)", inst))
    ]
    assert len(arg_matches) == 1, f"expected single ARG NODE_MAJOR=<int>, got {arg_matches}"
    arg_idx, default_major = arg_matches[0]
    assert default_major == "20", f"expected NODE_MAJOR default 20, got {default_major}"
    assert arg_idx < apt_idx, "ARG NODE_MAJOR must be declared before the apt-get nodejs RUN layer"


def test_dockerfile_apt_layer_installs_nodejs_and_npm_without_debian_patch_pin() -> None:
    dockerfile_text = DOCKERFILE_PATH.read_text(encoding="utf-8")
    instructions = _dockerfile_instructions(dockerfile_text)
    _, apt_run = _find_apt_node_layer(instructions)

    # Extract the apt-get install command segment before the next &&
    install_match = re.search(r"apt-get install\b[^&]+", apt_run)
    assert install_match is not None, "apt-get install command not found in apt layer"
    install_tokens = install_match.group(0).split()

    assert "nodejs" in install_tokens, "apt-get install must include unpinned nodejs"
    assert "npm" in install_tokens, "apt-get install must include unpinned npm"
    assert not re.search(r"\bnodejs=", dockerfile_text), (
        "must not hard-pin Debian nodejs patch version (breaks builds when Debian supersedes old patch)"
    )
    assert not re.search(r"\bnpm=", dockerfile_text), (
        "must not hard-pin Debian npm patch version (breaks builds when Debian supersedes old patch)"
    )


def test_dockerfile_apt_layer_guards_node_major_and_writes_receipt() -> None:
    instructions = _dockerfile_instructions(DOCKERFILE_PATH.read_text(encoding="utf-8"))
    _, apt_run = _find_apt_node_layer(instructions)

    # Captures live installed node & npm versions
    assert "node --version" in apt_run or "node -v" in apt_run
    assert "npm --version" in apt_run or "npm -v" in apt_run

    # Enforces major match against v${NODE_MAJOR}. and exits 1 on mismatch
    assert 'v${NODE_MAJOR}.' in apt_run
    assert "exit 1" in apt_run
    assert "node major mismatch" in apt_run

    # Writes JSON build receipt to /app/runtime-versions.json and logs it in build output
    assert "> /app/runtime-versions.json" in apt_run
    assert "cat /app/runtime-versions.json" in apt_run
    assert "dpkg-query" in apt_run
    assert '"node":' in apt_run and '"npm":' in apt_run and '"nodejs_deb":' in apt_run

    # Keeps apt list cleanup in the same layer
    assert "rm -rf /var/lib/apt/lists/*" in apt_run


@pytest.mark.parametrize(
    ("node_major", "node_v", "expect_ok"),
    [
        ("20", "v20.19.2", True),
        ("20", "v20.0.0", True),
        ("18", "v20.19.2", False),
        ("20", "v18.20.4", False),
        ("20", "v22.11.0", False),
        ("20", "v200.1.0", False),
        ("20", "20.19.2", False),
    ],
)
def test_dockerfile_node_major_case_guard_behavior(
    node_major: str, node_v: str, expect_ok: bool
) -> None:
    instructions = _dockerfile_instructions(DOCKERFILE_PATH.read_text(encoding="utf-8"))
    _, apt_run = _find_apt_node_layer(instructions)

    case_match = re.search(r"case\b.*?\besac", apt_run)
    assert case_match is not None, "expected POSIX case...esac major-version guard in apt RUN layer"
    guard_snippet = case_match.group(0)

    proc = subprocess.run(
        ["/bin/sh", "-c", f'NODE_MAJOR="$1"; node_v="$2"; {guard_snippet}', "--", node_major, node_v],
        capture_output=True,
        text=True,
        check=False,
    )
    if expect_ok:
        assert proc.returncode == 0, f"expected pass for {node_v} vs {node_major}, stderr={proc.stderr!r}"
        assert proc.stderr == ""
    else:
        assert proc.returncode == 1, f"expected exit 1 for {node_v} vs {node_major}, rc={proc.returncode}"
        assert "node major mismatch" in proc.stderr
        assert node_v in proc.stderr
        assert f"v{node_major}" in proc.stderr
