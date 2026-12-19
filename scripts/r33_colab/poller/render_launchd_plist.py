"""Render the R33 Colab Mac poller LaunchDaemon plist using stdlib ``plistlib`` (CR r4 F3b).

Replaces placeholder tokens across the entire parsed plist tree without ``sed`` or
``plutil -replace`` array-insertion bugs, fails closed if any ``__PLACEHOLDER__`` remains,
and verifies the rendered XML with ``plutil -lint``.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import plistlib
import re
import subprocess
import sys
from typing import Any, Mapping, Sequence

_PLACEHOLDER_RE = re.compile(r"__[A-Z0-9_]+__")
DEFAULT_TEMPLATE_PATH = Path(__file__).resolve().parent / "com.stockvision.r33-colab-poller.plist.template"
DEFAULT_PLUTIL_BIN = "/usr/bin/plutil"


def _replace_tree(node: Any, replacements: Mapping[str, str]) -> Any:
    if isinstance(node, str):
        out = node
        for key, value in replacements.items():
            if key in out:
                out = out.replace(key, value)
        return out
    if isinstance(node, list):
        return [_replace_tree(item, replacements) for item in node]
    if isinstance(node, tuple):
        return [_replace_tree(item, replacements) for item in node]
    if isinstance(node, dict):
        return {
            _replace_tree(k, replacements) if isinstance(k, str) else k: _replace_tree(v, replacements)
            for k, v in node.items()
        }
    return node


def _find_remaining_placeholders(node: Any) -> set[str]:
    found: set[str] = set()
    if isinstance(node, str):
        found.update(_PLACEHOLDER_RE.findall(node))
    elif isinstance(node, (list, tuple)):
        for item in node:
            found.update(_find_remaining_placeholders(item))
    elif isinstance(node, dict):
        for k, v in node.items():
            if isinstance(k, str):
                found.update(_PLACEHOLDER_RE.findall(k))
            found.update(_find_remaining_placeholders(v))
    return found


def render_plist_dict(
    template_obj: Mapping[str, Any],
    replacements: Mapping[str, str],
) -> dict[str, Any]:
    """Perform exact tree-wide placeholder replacement and raise if any placeholder remains."""
    clean_replacements: dict[str, str] = {}
    for key, val in replacements.items():
        k = str(key)
        v = str(val)
        if not k:
            continue
        clean_replacements[k] = v

    rendered = _replace_tree(dict(template_obj), clean_replacements)
    remaining = _find_remaining_placeholders(rendered)
    if remaining:
        raise ValueError(f"unresolved_plist_placeholders:{','.join(sorted(remaining))}")
    return rendered


def build_default_replacements(
    *,
    poller_user: str = "r33poller",
    poller_group: str = "staff",
    poller_home: str | None = None,
    python_bin: str | None = None,
    repo_root: str | None = None,
    config_path: str | None = None,
    secrets_path: str | None = None,
    state_path: str | None = None,
    log_dir: str | None = None,
    keychain_path: str | None = None,
) -> dict[str, str]:
    user = str(poller_user or "").strip()
    group = str(poller_group or "").strip()
    if not user or not group:
        raise ValueError("poller_user_and_group_required")
    home = str(poller_home or f"/Users/{user}").rstrip("/")
    return {
        "__POLLER_USER__": user,
        "__POLLER_GROUP__": group,
        "__POLLER_HOME__": home,
        "__PYTHON_BIN__": str(python_bin or f"{home}/.venv-r33-poller/bin/python"),
        "__REPO_ROOT__": str(repo_root or f"{home}/stockvision-poller-wt"),
        "__CONFIG_PATH__": str(config_path or f"{home}/.config/stockvision/r33_colab_poller.json"),
        "__SECRETS_PATH__": str(secrets_path or f"{home}/.config/stockvision/r33_colab_poller_secrets.json"),
        "__STATE_PATH__": str(state_path or f"{home}/.local/state/stockvision/r33_colab_poller_state.json"),
        "__LOG_DIR__": str(log_dir or f"{home}/.local/state/stockvision/logs"),
        "__KEYCHAIN_PATH__": str(keychain_path or f"{home}/Library/Keychains/login.keychain-db"),
    }


def render_launchd_plist_file(
    template_path: Path,
    output_path: Path,
    replacements: Mapping[str, str],
    *,
    run_plutil_lint: bool = True,
    plutil_bin: str = DEFAULT_PLUTIL_BIN,
) -> dict[str, Any]:
    """Render ``template_path`` to ``output_path``, fail on unresolved placeholders, and run ``plutil -lint``."""
    raw_bytes = Path(template_path).read_bytes()
    template_obj = plistlib.loads(raw_bytes)
    if not isinstance(template_obj, dict):
        raise ValueError("plist_template_root_must_be_dict")
    rendered = render_plist_dict(template_obj, replacements)
    xml_bytes = plistlib.dumps(rendered, fmt=plistlib.FMT_XML, sort_keys=False)

    out_path = Path(output_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_bytes(xml_bytes)

    if run_plutil_lint:
        proc = subprocess.run(
            [plutil_bin, "-lint", str(out_path)],
            capture_output=True,
            text=True,
            check=False,
            timeout=15.0,
        )
        if proc.returncode != 0:
            raise RuntimeError(
                f"plutil_lint_failed:rc={proc.returncode}:{(proc.stderr or proc.stdout or '').strip()}"
            )
    return rendered


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Render com.stockvision.r33-colab-poller.plist via plistlib + plutil -lint."
    )
    parser.add_argument("--template", type=Path, default=DEFAULT_TEMPLATE_PATH, help="Path to plist template.")
    parser.add_argument("--output", type=Path, required=True, help="Output plist file path.")
    parser.add_argument("--poller-user", default="r33poller", help="Dedicated non-admin macOS username.")
    parser.add_argument("--poller-group", default="staff", help="Dedicated macOS group name.")
    parser.add_argument("--poller-home", default=None, help="Dedicated user home directory.")
    parser.add_argument("--python-bin", default=None, help="Isolated Python 3.11+ executable path.")
    parser.add_argument("--repo-root", default=None, help="Dedicated detached repo checkout root.")
    parser.add_argument("--config-path", default=None, help="Path to poller non-secret JSON config.")
    parser.add_argument("--secrets-path", default=None, help="Path to poller 0600 secrets JSON config.")
    parser.add_argument("--state-path", default=None, help="Path to poller 0600 auth state JSON.")
    parser.add_argument("--log-dir", default=None, help="Directory for LaunchDaemon stdout/stderr logs.")
    parser.add_argument("--keychain-path", default=None, help="Path to dedicated user login.keychain-db.")
    parser.add_argument(
        "--skip-plutil-lint",
        action="store_true",
        help="Skip /usr/bin/plutil -lint (for non-macOS CI environments only).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    replacements = build_default_replacements(
        poller_user=args.poller_user,
        poller_group=args.poller_group,
        poller_home=args.poller_home,
        python_bin=args.python_bin,
        repo_root=args.repo_root,
        config_path=args.config_path,
        secrets_path=args.secrets_path,
        state_path=args.state_path,
        log_dir=args.log_dir,
        keychain_path=args.keychain_path,
    )
    render_launchd_plist_file(
        args.template,
        args.output,
        replacements,
        run_plutil_lint=not args.skip_plutil_lint,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
