"""C28-21 (CD-NEW-13, board#53): every `scripts.X` the controller runtime imports must ship in the image.

Why this contract exists: `.dockerignore` excludes `ml-controller/scripts/*` except an explicit
allowlist, so a runtime `scripts.X` import omitted from `.dockerignore` passes local unit tests
and only fails with `ModuleNotFoundError` when that code path executes in production.

Runtime = every controller `.py` except `tests/`, `scripts/` themselves and dot-prefixed dirs
(covers `routers/`, `graphs/`, `services/`, `*_main.py`).

SPEC: `output/dockerignore-scripts-contract-53-20261221/SPEC.md` (T2(b)).
T0 readback (`output/dockerignore-scripts-contract-53-20261221/evidence/t0_kv_r2.txt`, M1-c
2026-12-22) confirmed R2 is unused in prod (`l4R2Learning` absent, `l4Distribution.model_family`
absent, 0 `l4_r2_source_refresh` / `No module named ... scripts.` logs in 30d). Therefore
`.dockerignore` is intentionally unchanged and the two R2 violations stay in `KNOWN_UNSHIPPED`
— 隨刪除片 D 刪 R2 時一起拿掉; the test fails immediately if any new violation appears or once
those two are removed.
"""
import ast
from pathlib import Path
import warnings

CONTROLLER = Path(__file__).resolve().parents[1]
ROOT = CONTROLLER.parent
KNOWN_UNSHIPPED = {
    ('services/l4_r2_daily_shadow.py', 'l4_r2_source_refresh'),
    ('services/l4_r2_monthly.py', 'l4_r2_source_refresh'),
}


def shipped_scripts() -> set[str]:
    lines = [line.strip() for line in (ROOT / '.dockerignore').read_text(encoding='utf-8').splitlines()]
    assert 'ml-controller/scripts/*' in lines, 'scripts are no longer excluded by default; revisit this contract'
    prefix = '!ml-controller/scripts/'
    return {line[len(prefix):] for line in lines if line.startswith(prefix) and line != prefix}


def runtime_files():
    for path in sorted(CONTROLLER.rglob('*.py')):
        top = path.relative_to(CONTROLLER).parts[0]
        if top not in {'tests', 'scripts'} and not top.startswith('.'):
            yield path


def script_imports(path: Path):
    with warnings.catch_warnings():  # runtime sources' own Syntax/DeprecationWarnings are not this contract's
        warnings.simplefilter('ignore', SyntaxWarning)
        warnings.simplefilter('ignore', DeprecationWarning)
        tree = ast.parse(path.read_text(encoding='utf-8-sig'), filename=str(path))
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            parts = node.module.split('.')
            if parts[0] == 'scripts':
                yield from ([parts[1]] if len(parts) > 1 else [alias.name for alias in node.names])
        elif isinstance(node, ast.Import):
            for alias in node.names:
                parts = alias.name.split('.')
                if parts[0] == 'scripts' and len(parts) > 1:
                    yield parts[1]


def test_allowlisted_scripts_exist():
    for name in shipped_scripts():
        assert (CONTROLLER / 'scripts' / name).is_file(), name


def test_every_runtime_scripts_import_is_shipped_in_the_image():
    shipped = shipped_scripts()
    unshipped = {(path.relative_to(CONTROLLER).as_posix(), module)
                 for path in runtime_files() for module in script_imports(path)
                 if module + '.py' not in shipped}
    assert unshipped - KNOWN_UNSHIPPED == set(), 'add to the .dockerignore allowlist (or stop importing)'
    assert KNOWN_UNSHIPPED - unshipped == set(), 'violation removed: drop it from KNOWN_UNSHIPPED'


def test_the_scan_sees_the_shipped_imports_too():
    found = {module for path in runtime_files() for module in script_imports(path)}
    assert {'l4_distribution_refresh_job', 'l4_r2_source_refresh'} <= found
