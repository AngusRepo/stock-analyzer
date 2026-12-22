#!/usr/bin/env python3
"""Fail-closed check that no Python test file is collected by more than one CI suite.

Parses `ci/run_suite.sh` directly (single source of truth) and resolves the real
Python test files collected by every Python suite:
  - `controller-1..N` (via `ci/shard_controller.py` plus shard-1 extra suites like `cloudsql`)
  - `service`
  - `shioaji`
  - `r33_colab`
  - `hygiene`
  - any future Python suite added to `case "$suite" in`

Any test file collected by >= 2 suites that is not an exact match in `ALLOWED_OVERLAPS`
causes a non-zero exit (1) and prints stable failure IDs to stdout (summary to stderr).
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from fnmatch import fnmatch
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys

NON_PYTHON_SUITES = frozenset({"worker", "frontend", "*"})
REQUIRED_BASE_SUITES = ("service", "shioaji", "r33_colab", "hygiene")

# Explicit allowlist of intentional cross-suite overlaps.
# Key: repo-relative POSIX path.
# Value: (exact frozenset of suites allowed to collect this file, justification).
# If the file is collected by any additional suite outside the exact set (e.g. controller-1),
# the overlap is STILL rejected.
ALLOWED_OVERLAPS: dict[str, tuple[frozenset[str], str]] = {
    "scripts/r33_colab/verify_publish/tests/test_artifact_gate.py": (
        frozenset({"r33_colab", "service"}),
        "service installs CPU torch and runs only "
        "-k test_m7_torch_whitelist_subset_of_pytorch_weights_only_allowed_globals "
        "with REQUIRE_TORCH_CONTRACT_TEST=1; r33_colab does not install torch and skips it.",
    ),
    "scripts/r33_colab/rehearsal/tests/test_modal_loader_serving_parity.py": (
        frozenset({"r33_colab", "service"}),
        "service installs CPU torch/modal/neuralforecast and runs all rehearsal serving parity tests "
        "with REQUIRE_REHEARSAL_SERVICE_TESTS=1; r33_colab does not install torch/modal and skips them.",
    ),
}

PYTEST_OPTS_WITH_VALUE = frozenset({
    "-k",
    "-m",
    "-p",
    "-n",
    "-c",
    "-o",
    "--dist",
    "--junitxml",
    "--timeout",
    "--durations",
    "--rootdir",
    "--confcutdir",
    "--ignore",
    "--ignore-glob",
    "--maxfail",
    "--tb",
    "--basetemp",
})

CASE_START_RE = re.compile(r'^\s*case\s+"?\$suite"?\s+in\s*$')
NESTED_CASE_RE = re.compile(r'^\s*case\s+.+\s+in\s*$')
CASE_BRANCH_RE = re.compile(r'^\s*([A-Za-z0-9_.*|-]+)\)\s*(.*)$')
FOR_LOOP_RE = re.compile(r'^\s*for\s+([A-Za-z_][A-Za-z0-9_]*)\s+in\s+(.+?);\s*do\s*$')
SHARD1_GUARD_RE = re.compile(r'\[\s*"\$shard"\s*=\s*1\s*\]')
SHELL_PREFIX_KEYWORDS = frozenset({"then", "else", "do", "!"})
MAPFILE_OPTS_WITH_VALUE = frozenset({"-d", "-n", "-O", "-s", "-u", "-C", "-c"})
TRACKED_VAR_REF_RE = re.compile(
    r"^\$(?:([A-Za-z_][A-Za-z0-9_]*)|\{([A-Za-z_][A-Za-z0-9_]*)(?:\[[@*]\])?\})$"
)
VAR_ASSIGN_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)\+?=")
STDOUT_REDIR_RE = re.compile(r'(?:^|\s)1?>\s*(?:"([^"]+)"|\'([^\']+)\'|(\S+))')
STDIN_REDIR_RE = re.compile(r'(?:^|\s)0?<\s*(?:"([^"]+)"|\'([^\']+)\'|(\S+))')


def _strip_shell_comment(line: str) -> str:
    """Remove unquoted `# ...` shell comments."""
    in_single = False
    in_double = False
    escaped = False
    for idx, ch in enumerate(line):
        if escaped:
            escaped = False
            continue
        if ch == "\\" and not in_single:
            escaped = True
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == "#" and not in_single and not in_double:
            if idx == 0 or line[idx - 1].isspace():
                return line[:idx]
    return line


def _join_continuations(raw_lines: list[str]) -> list[str]:
    """Merge shell backslash-continued lines into single logical lines."""
    merged: list[str] = []
    buf = ""
    for raw in raw_lines:
        stripped_comment = _strip_shell_comment(raw).rstrip()
        if not stripped_comment and not buf:
            continue
        if stripped_comment.endswith("\\"):
            buf += stripped_comment[:-1] + " "
        else:
            buf += stripped_comment
            if buf.strip():
                merged.append(buf.strip())
            buf = ""
    if buf.strip():
        merged.append(buf.strip())
    return merged


def parse_suite_blocks(run_suite_text: str) -> dict[str, list[str]]:
    """Extract `case "$suite" in` branches from `ci/run_suite.sh`."""
    lines = run_suite_text.splitlines()
    case_depth = 0
    current_suite: str | None = None
    raw_blocks: dict[str, list[str]] = {}

    for raw in lines:
        cleaned = _strip_shell_comment(raw).strip()
        if case_depth == 0:
            if CASE_START_RE.match(cleaned):
                case_depth = 1
            continue

        if NESTED_CASE_RE.match(cleaned):
            case_depth += 1
            if current_suite is not None:
                raw_blocks[current_suite].append(raw)
            continue

        if cleaned == "esac":
            case_depth -= 1
            if case_depth == 0:
                if current_suite is not None:
                    raw_blocks[current_suite] = _join_continuations(raw_blocks[current_suite])
                    current_suite = None
                break
            if current_suite is not None:
                raw_blocks[current_suite].append(raw)
            continue

        if current_suite is None and case_depth == 1:
            m = CASE_BRANCH_RE.match(cleaned)
            if m:
                current_suite = m.group(1)
                raw_blocks[current_suite] = []
                tail = m.group(2).strip()
                if tail:
                    if tail.endswith(";;"):
                        body = tail[:-2].strip()
                        if body:
                            raw_blocks[current_suite].append(body)
                        raw_blocks[current_suite] = _join_continuations(raw_blocks[current_suite])
                        current_suite = None
                    else:
                        raw_blocks[current_suite].append(tail)
            continue

        if cleaned == ";;" and case_depth == 1 and current_suite is not None:
            raw_blocks[current_suite] = _join_continuations(raw_blocks[current_suite])
            current_suite = None
            continue

        if current_suite is not None:
            raw_blocks[current_suite].append(raw)

    if not raw_blocks:
        raise ValueError('Failed to parse `case "$suite" in` blocks from run_suite.sh')
    return raw_blocks


def _expand_simple_for_loops(lines: list[str]) -> list[str]:
    """Expand simple `for var in a b; do ... done` loops with literal word lists."""
    out: list[str] = []
    i = 0
    while i < len(lines):
        m = FOR_LOOP_RE.match(lines[i])
        if not m:
            out.append(lines[i])
            i += 1
            continue
        var_name = m.group(1)
        items_expr = m.group(2).strip()
        # Only expand literal static word lists (skip command substitutions like `$(grep ...)`).
        if "$(" in items_expr or "`" in items_expr:
            out.append(lines[i])
            i += 1
            continue
        try:
            items = shlex.split(items_expr)
        except ValueError:
            out.append(lines[i])
            i += 1
            continue
        body: list[str] = []
        depth = 1
        j = i + 1
        while j < len(lines) and depth > 0:
            line_s = lines[j].strip()
            if FOR_LOOP_RE.match(line_s):
                depth += 1
            elif line_s == "done":
                depth -= 1
                if depth == 0:
                    break
            body.append(lines[j])
            j += 1
        if depth != 0:
            out.append(lines[i])
            i += 1
            continue
        expanded_body = _expand_simple_for_loops(body)
        for item in items:
            for bline in expanded_body:
                replaced = bline.replace(f'"${var_name}"', item).replace(f"${var_name}", item)
                out.append(replaced)
        i = j + 1
    return out


def _normalize_rel(repo_root: Path, path: Path) -> str | None:
    """Resolve `path` and return its POSIX path relative to `repo_root`, or None if outside."""
    try:
        resolved = path.resolve()
        rel = resolved.relative_to(repo_root.resolve())
    except ValueError:
        return None
    return rel.as_posix()


def _is_python_test_file(name: str) -> bool:
    return name.endswith(".py") and (name.startswith("test_") or name.endswith("_test.py"))


def _run_shard_controller(
    repo_root: Path,
    shard_script: Path,
    shards: int,
) -> dict[str, set[str]]:
    """Run `ci/shard_controller.py` for shards 1..N to get exact controller shard ownership."""
    controller_dir = repo_root / "ml-controller"
    if not controller_dir.is_dir():
        raise RuntimeError(f"ml-controller directory missing under {repo_root}")
    if not shard_script.is_file():
        raise RuntimeError(f"shard_controller.py not found at {shard_script}")

    result: dict[str, set[str]] = {}
    for k in range(1, shards + 1):
        proc = subprocess.run(
            [sys.executable, str(shard_script), str(k), str(shards)],
            cwd=str(controller_dir),
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"shard_controller.py failed for shard {k}/{shards}: {proc.stderr.strip()}"
            )
        shard_files: set[str] = set()
        for line in proc.stdout.splitlines():
            entry = line.strip()
            if not entry:
                continue
            rel = _normalize_rel(repo_root, controller_dir / entry)
            if rel is not None:
                shard_files.add(rel)
        result[f"controller-{k}"] = shard_files
    return result


def _collect_from_find(tokens: list[str], cwd: Path, repo_root: Path) -> tuple[set[str], bool]:
    """Evaluate `find <root> [-maxdepth N] [-type f] [-name pat] [! -name pat]` for `.py` files.

    Returns `(collected_paths, is_python_test_collector)`.
    """
    if not tokens or tokens[0] != "find":
        return set(), False
    roots: list[str] = []
    idx = 1
    while idx < len(tokens) and not tokens[idx].startswith("-") and tokens[idx] != "!":
        roots.append(tokens[idx])
        idx += 1
    if not roots:
        return set(), False

    maxdepth: int | None = None
    include_names: list[str] = []
    exclude_names: list[str] = []
    negate = False
    while idx < len(tokens):
        tok = tokens[idx]
        if tok in ("!", "-not"):
            negate = True
            idx += 1
            continue
        if tok == "-maxdepth" and idx + 1 < len(tokens):
            try:
                maxdepth = int(tokens[idx + 1])
            except ValueError:
                pass
            idx += 2
            negate = False
            continue
        if tok == "-name" and idx + 1 < len(tokens):
            pat = tokens[idx + 1]
            if negate:
                exclude_names.append(pat)
            else:
                include_names.append(pat)
            idx += 2
            negate = False
            continue
        if tok in ("-type", "-path", "-iname", "-mindepth") and idx + 1 < len(tokens):
            idx += 2
            negate = False
            continue
        negate = False
        idx += 1

    if not include_names or not any(".py" in p for p in include_names):
        return set(), False

    found: set[str] = set()
    for raw_root in roots:
        if "$" in raw_root:
            continue
        base = (cwd / raw_root).resolve()
        if not base.exists():
            continue
        if base.is_file():
            name = base.name
            if any(fnmatch(name, p) for p in include_names) and not any(
                fnmatch(name, p) for p in exclude_names
            ):
                rel = _normalize_rel(repo_root, base)
                if rel:
                    found.add(rel)
            continue
        for dirpath, dirnames, filenames in os.walk(base):
            rel_dir = Path(dirpath).relative_to(base)
            depth = 0 if rel_dir == Path(".") else len(rel_dir.parts)
            if maxdepth is not None and depth + 1 >= maxdepth:
                dirnames[:] = []
            if maxdepth is not None and depth >= maxdepth:
                continue
            for fname in filenames:
                if not fname.endswith(".py"):
                    continue
                if not any(fnmatch(fname, p) for p in include_names):
                    continue
                if any(fnmatch(fname, p) for p in exclude_names):
                    continue
                rel = _normalize_rel(repo_root, Path(dirpath) / fname)
                if rel:
                    found.add(rel)
    return found, True


def _collect_from_ls_pipeline(
    segment: str,
    cwd: Path,
    repo_root: Path,
) -> tuple[set[str], bool]:
    """Evaluate `ls <py-glob> [| grep -v <regex>]`.

    Returns `(collected_paths, is_python_test_collector)`.
    """
    pipe_parts = [p.strip() for p in segment.split("|")]
    if not pipe_parts:
        return set(), False
    try:
        ls_tokens = shlex.split(pipe_parts[0])
    except ValueError:
        return set(), False
    if not ls_tokens or ls_tokens[0] != "ls":
        return set(), False

    globs = [t for t in ls_tokens[1:] if not t.startswith("-") and ".py" in t and "$" not in t]
    if not globs:
        return set(), False

    exclude_regexes: list[str] = []
    for part in pipe_parts[1:]:
        try:
            gtok = shlex.split(part)
        except ValueError:
            continue
        if gtok and gtok[0] == "grep" and "-v" in gtok:
            # Take last non-flag token as regex pattern
            pats = [t for t in gtok[1:] if not t.startswith("-")]
            if pats:
                exclude_regexes.append(pats[-1])

    found: set[str] = set()
    for pat in globs:
        for match in sorted(cwd.glob(pat)):
            if not match.is_file():
                continue
            rel_to_cwd = match.relative_to(cwd).as_posix()
            if any(re.search(rx, rel_to_cwd) or re.search(rx, match.name) for rx in exclude_regexes):
                continue
            rel = _normalize_rel(repo_root, match)
            if rel:
                found.add(rel)
    return found, True


def _extract_mapfile_var(tokens: list[str]) -> str | None:
    """Return the destination array variable name of a `mapfile`/`readarray` command."""
    if not tokens or tokens[0] not in ("mapfile", "readarray"):
        return None
    i = 1
    while i < len(tokens):
        tok = tokens[i]
        if tok in MAPFILE_OPTS_WITH_VALUE:
            i += 2
            continue
        if tok == "--":
            i += 1
            break
        if tok.startswith("-"):
            i += 1
            continue
        return tok if re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", tok) else None
    if i < len(tokens) and re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", tokens[i]):
        return tokens[i]
    return "MAPFILE"


def _extract_redir_target(pattern: re.Pattern[str], segment: str) -> str | None:
    """Return the first redirection target matching `pattern` in `segment`."""
    m = pattern.search(segment)
    if not m:
        return None
    return m.group(1) or m.group(2) or m.group(3)


def _is_tracked_var_reference(target: str, tracked_vars: set[str]) -> bool:
    """Return True iff `target` is a pure reference to a variable in `tracked_vars`."""
    m = TRACKED_VAR_REF_RE.match(target)
    if not m:
        return False
    var_name = m.group(1) or m.group(2)
    return var_name in tracked_vars


def _collect_from_pytest_or_python(
    tokens: list[str],
    cwd: Path,
    repo_root: Path,
    *,
    tracked_vars: set[str] | None = None,
    suite_label: str = "",
) -> set[str]:
    """Collect explicit test files/dirs passed to `pytest` or direct `python .../test_*.py`."""
    if not tokens:
        return set()

    # Strip leading env assignments like `PYTHONPATH=...` or `REQUIRE_TORCH_CONTRACT_TEST=1`
    idx = 0
    while idx < len(tokens) and re.match(r"^[A-Za-z_][A-Za-z0-9_]*=", tokens[idx]):
        idx += 1
    cmd_tokens = tokens[idx:]
    if not cmd_tokens:
        return set()

    # Check if command invokes pytest (`pytest ...` or `<python> -m pytest ...`)
    pytest_start: int | None = None
    if os.path.basename(cmd_tokens[0]) == "pytest":
        pytest_start = 1
    elif (
        len(cmd_tokens) >= 3
        and ("python" in os.path.basename(cmd_tokens[0]))
        and cmd_tokens[1] == "-m"
        and cmd_tokens[2] == "pytest"
    ):
        pytest_start = 3

    found: set[str] = set()
    if pytest_start is not None:
        known_vars = tracked_vars or set()
        i = pytest_start
        while i < len(cmd_tokens):
            tok = cmd_tokens[i]
            if tok in PYTEST_OPTS_WITH_VALUE:
                i += 2
                continue
            if tok.startswith("-"):
                i += 1
                continue
            # Strip nodeid suffix (`path/to/test_x.py::TestCls::test_fn`)
            target = tok.split("::", 1)[0]
            if not target:
                i += 1
                continue
            if "$" in target:
                if _is_tracked_var_reference(target, known_vars):
                    i += 1
                    continue
                suite_ctx = f" in suite `{suite_label}`" if suite_label else ""
                raise ValueError(
                    f"unresolved pytest target `{target}`{suite_ctx} "
                    "(not populated by a tracked find/ls/shard_controller mapfile)"
                )
            candidate = (cwd / target).resolve()
            if candidate.is_file() and candidate.suffix == ".py":
                rel = _normalize_rel(repo_root, candidate)
                if rel:
                    found.add(rel)
            elif candidate.is_dir():
                for py_file in sorted(candidate.rglob("*.py")):
                    if _is_python_test_file(py_file.name):
                        rel = _normalize_rel(repo_root, py_file)
                        if rel:
                            found.add(rel)
            i += 1
        return found

    # Direct python execution of a test script: `"$hygiene_py" "$tools/test_check_repo_hygiene.py"`
    head_base = os.path.basename(cmd_tokens[0])
    if "python" in head_base or head_base in ("$hygiene_py", "${hygiene_py}"):
        for tok in cmd_tokens[1:]:
            if tok.startswith("-"):
                continue
            expanded = tok.replace("$tools/", "ci/").replace("${tools}/", "ci/")
            if "$" in expanded:
                continue
            candidate = (repo_root / expanded) if tok.startswith(("$tools/", "${tools}/")) else (cwd / expanded)
            if candidate.is_file() and _is_python_test_file(candidate.name):
                rel = _normalize_rel(repo_root, candidate)
                if rel:
                    found.add(rel)
            break
    return found


def _split_top_level(expr: str) -> list[str]:
    """Split a shell line on `&&`, `||`, `;` outside quotes and `$(...)`/`<(...)`."""
    parts: list[str] = []
    cur: list[str] = []
    in_single = False
    in_double = False
    paren_depth = 0
    i = 0
    n = len(expr)
    while i < n:
        ch = expr[i]
        if ch == "\\" and not in_single and i + 1 < n:
            cur.append(ch)
            cur.append(expr[i + 1])
            i += 2
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
            cur.append(ch)
            i += 1
            continue
        if ch == '"' and not in_single:
            in_double = not in_double
            cur.append(ch)
            i += 1
            continue
        if not in_single and not in_double:
            if ch == "(":
                paren_depth += 1
            elif ch == ")" and paren_depth > 0:
                paren_depth -= 1
            if paren_depth == 0:
                if expr[i : i + 2] in ("&&", "||"):
                    seg = "".join(cur).strip()
                    if seg:
                        parts.append(seg)
                    cur = []
                    i += 2
                    continue
                if ch == ";":
                    seg = "".join(cur).strip()
                    if seg:
                        parts.append(seg)
                    cur = []
                    i += 1
                    continue
        cur.append(ch)
        i += 1
    tail = "".join(cur).strip()
    if tail:
        parts.append(tail)
    return parts


def _extract_process_substitutions(line: str) -> list[str]:
    """Extract inner commands from `<(...)` process substitutions."""
    results: list[str] = []
    i = 0
    n = len(line)
    in_single = False
    in_double = False
    while i < n:
        ch = line[i]
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif not in_single and not in_double and line[i : i + 2] == "<(":
            depth = 1
            start = i + 2
            j = start
            sub_single = False
            sub_double = False
            while j < n and depth > 0:
                c = line[j]
                if c == "'" and not sub_double:
                    sub_single = not sub_single
                elif c == '"' and not sub_single:
                    sub_double = not sub_double
                elif not sub_single and not sub_double:
                    if c == "(":
                        depth += 1
                    elif c == ")":
                        depth -= 1
                j += 1
            if depth == 0:
                results.append(line[start : j - 1].strip())
                i = j
                continue
        i += 1
    return results


def _process_shell_segment(
    segment: str,
    cwd: Path,
    repo_root: Path,
    shard_script: Path,
    shards: int,
    target_suites: list[str],
    suite_files: dict[str, set[str]],
    *,
    tracked_vars: set[str],
    shard_output_files: set[str],
    suite_label: str,
) -> tuple[Path, bool]:
    """Process one shell command segment, updating `cwd` and recording collected Python tests.

    Returns `(updated_cwd, used_tracked_collector)`.
    """
    seg = segment.strip()
    if not seg:
        return cwd, False

    # Strip trailing redirections like `> "$RUNNER_TEMP/..."` or `2>/dev/null`
    seg_no_redir = re.sub(r'\s*(?:[0-9]*>>?|<)\s*(?:"[^"]*"|\'[^\']*\'|\S+)', "", seg).strip()
    if not seg_no_redir:
        return cwd, False

    # Pure subshell wrapper `( ... )`
    if seg_no_redir.startswith("(") and seg_no_redir.endswith(")"):
        inner = seg_no_redir[1:-1].strip()
        sub_cwd = cwd
        any_collector = False
        for sub_seg in _split_top_level(inner):
            sub_cwd, used = _process_shell_segment(
                sub_seg,
                sub_cwd,
                repo_root,
                shard_script,
                shards,
                target_suites,
                suite_files,
                tracked_vars=tracked_vars,
                shard_output_files=shard_output_files,
                suite_label=suite_label,
            )
            any_collector = any_collector or used
        return cwd, any_collector  # Subshell does not mutate outer cwd

    # Check for `<(...)` process substitutions (e.g. `mapfile -t arr < <(cd .. && find ...)`)
    proc_subs = _extract_process_substitutions(seg)
    if proc_subs:
        prefix = seg.split("<(", 1)[0].rstrip()
        if prefix.endswith("<"):
            prefix = prefix[:-1].rstrip()
        mapfile_var: str | None = None
        try:
            prefix_tokens = shlex.split(prefix)
        except ValueError:
            prefix_tokens = []
        while prefix_tokens and prefix_tokens[0] in SHELL_PREFIX_KEYWORDS:
            prefix_tokens = prefix_tokens[1:]
        mapfile_var = _extract_mapfile_var(prefix_tokens)

        any_collector = False
        for inner in proc_subs:
            sub_cwd = cwd
            for sub_seg in _split_top_level(inner):
                sub_cwd, used = _process_shell_segment(
                    sub_seg,
                    sub_cwd,
                    repo_root,
                    shard_script,
                    shards,
                    target_suites,
                    suite_files,
                    tracked_vars=tracked_vars,
                    shard_output_files=shard_output_files,
                    suite_label=suite_label,
                )
                any_collector = any_collector or used
        if mapfile_var is not None:
            if any_collector:
                tracked_vars.add(mapfile_var)
            else:
                tracked_vars.discard(mapfile_var)
        return cwd, any_collector

    # `cd <dir>`
    try:
        tokens = shlex.split(seg_no_redir)
    except ValueError:
        return cwd, False
    while tokens and tokens[0] in SHELL_PREFIX_KEYWORDS:
        tokens = tokens[1:]
    if not tokens:
        return cwd, False

    if tokens[0] == "cd" and len(tokens) >= 2 and "$" not in tokens[1]:
        return (cwd / tokens[1]).resolve(), False

    # `mapfile -t files < "$RUNNER_TEMP/shard.txt"` (stdin redir from shard_controller output)
    mapfile_var = _extract_mapfile_var(tokens)
    if mapfile_var is not None:
        stdin_src = _extract_redir_target(STDIN_REDIR_RE, seg)
        if stdin_src is not None and stdin_src in shard_output_files:
            tracked_vars.add(mapfile_var)
            return cwd, True
        tracked_vars.discard(mapfile_var)
        return cwd, False

    # Direct shell variable assignment/mutation invalidates any prior tracked `mapfile` variable.
    assign_match = VAR_ASSIGN_RE.match(tokens[0])
    if assign_match:
        var_name = assign_match.group(1)
        if (
            len(tokens) == 1
            or tokens[0].startswith(f"{var_name}=(")
            or tokens[0].startswith(f"{var_name}+=(")
        ):
            tracked_vars.discard(var_name)
            return cwd, False

    # `shard_controller.py`
    if any("shard_controller.py" in t for t in tokens):
        shard_map = _run_shard_controller(repo_root, shard_script, shards)
        for sname, files in shard_map.items():
            suite_files[sname].update(files)
        stdout_dest = _extract_redir_target(STDOUT_REDIR_RE, seg)
        if stdout_dest is not None:
            shard_output_files.add(stdout_dest)
        return cwd, True

    collected: set[str] = set()
    used_collector = False
    if tokens[0] == "find":
        # Take only the `find` command before any pipe
        find_part = seg_no_redir.split("|", 1)[0].strip()
        try:
            find_tokens = shlex.split(find_part)
        except ValueError:
            find_tokens = tokens
        found, used_collector = _collect_from_find(find_tokens, cwd, repo_root)
        collected.update(found)
    elif tokens[0] == "ls":
        found, used_collector = _collect_from_ls_pipeline(seg_no_redir, cwd, repo_root)
        collected.update(found)
    else:
        # Handle pipes by inspecting the first command, or direct python/pytest call
        first_cmd = seg_no_redir.split("|", 1)[0].strip()
        try:
            first_tokens = shlex.split(first_cmd)
        except ValueError:
            first_tokens = tokens
        collected.update(
            _collect_from_pytest_or_python(
                first_tokens,
                cwd,
                repo_root,
                tracked_vars=tracked_vars,
                suite_label=suite_label,
            )
        )

    if collected:
        for sname in target_suites:
            suite_files[sname].update(collected)
    return cwd, used_collector


def collect_python_suite_files(
    repo_root: Path,
    run_suite_path: Path,
    shards: int = 6,
) -> dict[str, set[str]]:
    """Collect the repo-relative Python test files run by each CI suite in `run_suite.sh`."""
    if shards < 1:
        raise ValueError(f"shards must be >= 1, got {shards}")
    run_suite_text = run_suite_path.read_text(encoding="utf-8")
    blocks = parse_suite_blocks(run_suite_text)
    shard_script = run_suite_path.parent / "shard_controller.py"
    if not shard_script.is_file():
        shard_script = repo_root / "ci" / "shard_controller.py"

    suite_files: dict[str, set[str]] = defaultdict(set)
    for pattern, raw_lines in blocks.items():
        if pattern in NON_PYTHON_SUITES:
            continue

        lines = _expand_simple_for_loops(raw_lines)
        is_controller = pattern == "controller-*"
        if is_controller:
            for k in range(1, shards + 1):
                suite_files.setdefault(f"controller-{k}", set())
            target_suites = [f"controller-{k}" for k in range(1, shards + 1)]
        else:
            suite_files.setdefault(pattern, set())
            target_suites = [pattern]

        cwd_stack: list[Path] = [repo_root.resolve()]
        tracked_vars: set[str] = set()
        shard_output_files: set[str] = set()
        for line in lines:
            stripped = line.strip()
            if not stripped:
                continue
            if is_controller and SHARD1_GUARD_RE.search(stripped):
                target_suites = ["controller-1"]
                continue
            if stripped == "(":
                cwd_stack.append(cwd_stack[-1])
                continue
            if stripped == ")" or stripped.startswith(") ||") or stripped.startswith(") &&"):
                if len(cwd_stack) > 1:
                    cwd_stack.pop()
                continue

            suite_label = target_suites[0] if len(target_suites) == 1 else pattern
            for seg in _split_top_level(stripped):
                cwd_stack[-1], _ = _process_shell_segment(
                    seg,
                    cwd_stack[-1],
                    repo_root,
                    shard_script,
                    shards,
                    target_suites,
                    suite_files,
                    tracked_vars=tracked_vars,
                    shard_output_files=shard_output_files,
                    suite_label=suite_label,
                )

    return dict(suite_files)


def validate_suite_collection(
    suite_files: dict[str, set[str]],
    *,
    shards: int = 6,
    require_non_empty: bool = True,
) -> list[str]:
    """Fail-closed sanity check that every expected Python suite was parsed and collected files."""
    errors: list[str] = []
    expected = [f"controller-{k}" for k in range(1, shards + 1)] + list(REQUIRED_BASE_SUITES)
    for sname in expected:
        if sname not in suite_files:
            errors.append(f"missing expected suite `{sname}` in run_suite.sh")
        elif require_non_empty and not suite_files[sname]:
            errors.append(f"suite `{sname}` collected 0 Python test files")
    return errors


def find_overlaps(
    suite_files: dict[str, set[str]],
    *,
    allowed_overlaps: dict[str, tuple[frozenset[str], str]] | None = None,
) -> dict[str, list[str]]:
    """Return `{rel_path: sorted_suites}` for every test file collected by >= 2 suites
    that is not an exact match in `allowed_overlaps`."""
    allow = ALLOWED_OVERLAPS if allowed_overlaps is None else allowed_overlaps
    owners: dict[str, set[str]] = defaultdict(set)
    for suite, files in suite_files.items():
        for rel_path in files:
            owners[rel_path].add(suite)

    overlaps: dict[str, list[str]] = {}
    for rel_path in sorted(owners):
        suites = owners[rel_path]
        if len(suites) < 2:
            continue
        allowed = allow.get(rel_path)
        if allowed is not None and suites == allowed[0]:
            continue
        overlaps[rel_path] = sorted(suites)
    return overlaps


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    default_ci_dir = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(
        description="Check that no Python test file is collected by >= 2 CI suites."
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=default_ci_dir.parent,
        help="Repository root directory.",
    )
    parser.add_argument(
        "--run-suite",
        type=Path,
        default=default_ci_dir / "run_suite.sh",
        help="Path to ci/run_suite.sh to analyze.",
    )
    parser.add_argument(
        "--shards",
        type=int,
        default=int(os.environ.get("CONTROLLER_SHARDS", "6")),
        help="Number of controller shards (default: CONTROLLER_SHARDS or 6).",
    )
    parser.add_argument(
        "--allow-empty-suite",
        action="store_true",
        help="Do not fail if an expected suite collects 0 files (for minimal test fixtures).",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Print per-suite counts and allowlisted overlaps to stderr.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        suite_files = collect_python_suite_files(
            args.repo_root,
            args.run_suite,
            shards=args.shards,
        )
    except Exception as exc:
        print(f"suite-overlap-error: {exc}")
        print(f"ERROR: failed to collect CI suite test files: {exc}", file=sys.stderr)
        return 1

    validation_errors = validate_suite_collection(
        suite_files,
        shards=args.shards,
        require_non_empty=not args.allow_empty_suite,
    )
    overlaps = find_overlaps(suite_files)

    if args.verbose:
        for sname in sorted(suite_files):
            print(f"  {sname}: {len(suite_files[sname])} files", file=sys.stderr)
        for rel_path, (suites, reason) in sorted(ALLOWED_OVERLAPS.items()):
            print(
                f"  allowlisted: {rel_path} ({', '.join(sorted(suites))}) -- {reason}",
                file=sys.stderr,
            )

    if validation_errors or overlaps:
        for err in validation_errors:
            print(f"suite-overlap-error: {err}")
        for rel_path, suites in overlaps.items():
            print(f"suite-overlap: {rel_path} ({', '.join(suites)})")
        print(
            f"FAIL: {len(overlaps)} unallowlisted overlapping test file(s), "
            f"{len(validation_errors)} validation error(s).",
            file=sys.stderr,
        )
        return 1

    total_files = len({f for files in suite_files.values() for f in files})
    print(
        f"OK: checked {total_files} unique Python test files across {len(suite_files)} suites "
        f"(0 unallowlisted overlaps, {len(ALLOWED_OVERLAPS)} allowlisted).",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
