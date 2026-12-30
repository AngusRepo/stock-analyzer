"""The dedicated execution gateway image copies an explicit file allowlist.

Every `services.*` module reachable from `execution_gateway_app.py`, including
function-local lazy imports, must be in that allowlist. On 2026-10-06 the
gateway was rebuilt without `services/verified_read_observation.py` (lazily
imported by `D1DomainClient.query` and `kv_client.get`), so every shadow
validation returned `execution_control_plane_unavailable:ModuleNotFoundError`.
"""

from __future__ import annotations

import ast
import os
import re
import subprocess
import sys
import textwrap
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
CONTROLLER = ROOT / "ml-controller"
DOCKERFILE = ROOT / "Dockerfile.execution-gateway"
REQUIREMENTS = CONTROLLER / "requirements-execution-gateway.txt"
ENTRYPOINT = CONTROLLER / "execution_gateway_app.py"
COPY_RE = re.compile(r"^COPY\s+(?:--\S+\s+)*ml-controller/(\S+)\s+/app/(\S+)\s*$")


def _image_files() -> dict[str, str]:
    copied: dict[str, str] = {}
    for line in DOCKERFILE.read_text(encoding="utf-8").splitlines():
        match = COPY_RE.match(line.strip())
        if match:
            assert match.group(1) == match.group(2), line
            copied[match.group(2)] = match.group(1)
    return copied


def _imports(path: Path) -> tuple[set[str], set[str], set[str]]:
    """Return (services modules, pg_mirror modules, other top-level modules) imported anywhere in the file."""
    services: set[str] = set()
    pg_mirror: set[str] = set()
    others: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.startswith("services."):
                    services.add(alias.name.split(".")[1])
                elif alias.name.startswith("pg_mirror."):
                    pg_mirror.add(alias.name.split(".")[1])
                elif alias.name not in {"services", "pg_mirror"}:
                    others.add(alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom) and node.level:
            raise AssertionError(f"{path}: relative import is not resolved by the image closure check")
        elif isinstance(node, ast.Call) and getattr(node.func, "attr", getattr(node.func, "id", "")) in {
            "import_module", "__import__",
        }:
            raise AssertionError(f"{path}: dynamic import is not resolved by the image closure check")
        elif isinstance(node, ast.ImportFrom) and node.module:
            if node.module == "services":
                services.update(alias.name for alias in node.names)
            elif node.module.startswith("services."):
                services.add(node.module.split(".")[1])
            elif node.module == "pg_mirror":
                pg_mirror.update(alias.name for alias in node.names)
            elif node.module.startswith("pg_mirror."):
                pg_mirror.add(node.module.split(".")[1])
            elif node.module != "__future__":
                others.add(node.module.split(".")[0])
    return services, pg_mirror, others


def _closure() -> tuple[set[str], set[str], set[str]]:
    seen_services: set[str] = set()
    seen_pg_mirror: set[str] = set()
    third_party: set[str] = set()
    pending = [ENTRYPOINT, CONTROLLER / "services" / "__init__.py"]
    while pending:
        services, pg_mirror, others = _imports(pending.pop())
        third_party |= {name for name in others if name not in sys.stdlib_module_names}
        for name in services - seen_services:
            seen_services.add(name)
            source = CONTROLLER / "services" / f"{name}.py"
            assert source.is_file(), f"services.{name} imported by the gateway does not exist"
            pending.append(source)
        for name in pg_mirror - seen_pg_mirror:
            seen_pg_mirror.add(name)
            source = CONTROLLER / "pg_mirror" / f"{name}.py"
            assert source.is_file(), f"pg_mirror.{name} imported by the gateway does not exist"
            pending.append(source)
    return seen_services, seen_pg_mirror, third_party


def test_gateway_image_copies_every_reachable_services_module() -> None:
    copied = _image_files()
    services, pg_mirror, _ = _closure()
    assert "execution_gateway_app.py" in copied
    assert "services/__init__.py" in copied
    missing = sorted(f"services/{name}.py" for name in services if f"services/{name}.py" not in copied)
    if pg_mirror:
        if "pg_mirror/__init__.py" not in copied:
            missing.append("pg_mirror/__init__.py")
        missing.extend(sorted(f"pg_mirror/{name}.py" for name in pg_mirror if f"pg_mirror/{name}.py" not in copied))
    assert missing == [], f"Dockerfile.execution-gateway must COPY {missing}"


def test_gateway_third_party_imports_are_pinned_in_gateway_requirements() -> None:
    pinned = {
        re.split(r"[\[=<>~!]", line.strip(), maxsplit=1)[0].lower().replace("-", "_")
        for line in REQUIREMENTS.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    }
    _, _, third_party = _closure()
    assert sorted(third_party - pinned) == []


def test_gateway_psycopg_requirement_matches_controller_binary_pin() -> None:
    controller_reqs = (CONTROLLER / "requirements.txt").read_text(encoding="utf-8").splitlines()
    gateway_reqs = REQUIREMENTS.read_text(encoding="utf-8").splitlines()
    ctl_psycopg = [l.strip() for l in controller_reqs if l.strip().startswith("psycopg")]
    gw_psycopg = [l.strip() for l in gateway_reqs if l.strip().startswith("psycopg")]
    assert ctl_psycopg and gw_psycopg == ctl_psycopg, (
        f"gateway psycopg pin {gw_psycopg!r} must match controller {ctl_psycopg!r} "
        "(python:3.11-slim has no system libpq5 so [binary] is required)"
    )


def _materialize_gateway_image_layout(dest: Path, *, omit: set[str] = frozenset()) -> None:
    for relative in _image_files():
        if relative in omit:
            continue
        target = dest / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((CONTROLLER / relative).read_bytes())


def _run_isolated_gateway_probe(layout_dir: Path, script: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-I", "-c", script, str(layout_dir)],
        capture_output=True, text=True, cwd=layout_dir, timeout=60,
        # Minimal env: the runner's D1 routing / mining flags must not leak into the image layout.
        env={"PATH": os.environ.get("PATH", ""), "MULTI_D1_ACTIVE_DOMAINS": "execution"},
    )


def test_gateway_control_plane_reads_import_inside_image_layout(tmp_path: Path) -> None:
    # Rebuild the image's /app layout strictly from Dockerfile.execution-gateway COPY lines
    # and run actual queries in BOTH D1 mode and PG mode (catching lazy imports at runtime).
    _materialize_gateway_image_layout(tmp_path)
    script = textwrap.dedent(
        """
        import os, sys
        sys.path.insert(0, sys.argv[1])
        os.environ.update({"CF_D1_DB_ID": "legacy", "CF_D1_EXECUTION_DB_ID": "execution",
                           "CF_API_TOKEN": "test", "CF_ACCOUNT_ID": "test", "CF_KV_NAMESPACE_ID": "test"})
        import execution_gateway_app  # noqa: F401
        from services import d1_client, d1_domain_client, kv_client, pg_d1_adapter
        from services.broker_execution_repository import D1BrokerExecutionRepository
        from services.pg_native_routing import flow_routing_scope, freeze_flow_routing

        # 1) D1 mode query via repository (exercises lazy pg_d1_adapter import in d1_domain_client/d1_client)
        d1_calls = []
        d1_client._post = lambda body, timeout=0, database_id=None: (
            d1_calls.append((database_id, body)) or {"result": [{"results": [{"n": 0}]}]}
        )
        kv_client._get_remote = lambda key, timeout=0, strict=False: (
            '{"mode": "d1_only"}' if key == "db:routing:v1:execution" else '{"system": {}}'
        )
        with flow_routing_scope(freeze_flow_routing(["execution"])):
            assert D1BrokerExecutionRepository().daily_side_order_count("2026-11-30", "sell") == 0
        assert len(d1_calls) == 1
        from services.finlab_execution_shadow_service import _default_risk_loader
        assert _default_risk_loader() == {"system": {}}

        # 2) PG mode query: verify pg_d1_adapter + PgConnectionPool + registry resolution + fail-closed missing SQL
        pg_calls = []

        class _FakeCursor:
            def __init__(self):
                self.description = [type("Col", (), {"name": "n"})()]
                self.rowcount = 1
            def __enter__(self):
                return self
            def __exit__(self, *args):
                return False
            def execute(self, sql, params=None, **kwargs):
                if not str(sql).startswith("SET LOCAL "):
                    pg_calls.append((sql, tuple(params or ())))
            def fetchall(self):
                return [(7,)]

        class _FakeConn:
            closed = False
            info = type("Info", (), {"transaction_status": 0})()
            def cursor(self):
                return _FakeCursor()
            def commit(self):
                pass
            def rollback(self):
                pass
            def close(self):
                self.closed = True

        d1_sql = "SELECT COUNT(*) AS n FROM execution_orders WHERE trade_date=?"
        reg = pg_d1_adapter.PgSqlRegistry.from_json_payload({
            "schema_version": "pg-sql-registry-v1",
            "entries": [{
                "domain": "execution",
                "d1_sql": d1_sql,
                "pg_sql": "SELECT COUNT(*) AS n FROM execution.execution_orders WHERE trade_date = %s",
                "is_write": False,
                "param_map": [0],
            }],
        })
        prev_reg = pg_d1_adapter.get_active_pg_sql_registry()
        prev_cursor_fn = pg_d1_adapter._open_fidelity_raw_cursor
        kv_client._get_remote = lambda key, timeout=0, strict=False: '{"mode": "pg_only"}'
        d1_calls_before_pg = len(d1_calls)
        fake_pool = pg_d1_adapter.PgConnectionPool(max_size=2, connect_fn=lambda: _FakeConn())
        try:
            pg_d1_adapter._open_fidelity_raw_cursor = lambda conn: conn.cursor()
            pg_d1_adapter.register_pg_sql_registry(reg)
            pg_d1_adapter.set_process_pg_pool(fake_pool)
            exec_client = d1_domain_client.client_for_domain("execution")
            with flow_routing_scope(freeze_flow_routing(["execution"])):
                rows = exec_client.query(d1_sql, ["2026-11-30"])
                assert rows == [{"n": 7}], rows
                # Also exercise d1_client.query lazy import path under PG mode
                rows_direct = d1_client.query(d1_sql, ["2026-11-30"], database_id="execution")
                assert rows_direct == [{"n": 7}], rows_direct
                # Unregistered SQL in PG mode must fail closed with PgSqlMissingError (0 D1 fallback)
                try:
                    exec_client.query("SELECT 1 AS unregistered", [])
                    raise AssertionError("expected PgSqlMissingError")
                except pg_d1_adapter.PgSqlMissingError:
                    pass
        finally:
            pg_d1_adapter._open_fidelity_raw_cursor = prev_cursor_fn
            pg_d1_adapter.set_process_pg_pool(None)
            pg_d1_adapter.register_pg_sql_registry(prev_reg)
        assert len(pg_calls) == 2
        assert len(d1_calls) == d1_calls_before_pg
        print("ok")
        """
    )
    result = _run_isolated_gateway_probe(tmp_path, script)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "ok"


def test_gateway_image_layout_fails_red_when_lazy_import_file_missing(tmp_path: Path) -> None:
    # Negative proof: omitting pg_d1_adapter.py must fail with ModuleNotFoundError even in D1 mode.
    _materialize_gateway_image_layout(tmp_path, omit={"services/pg_d1_adapter.py"})
    script = textwrap.dedent(
        """
        import os, sys
        sys.path.insert(0, sys.argv[1])
        os.environ.update({"CF_D1_DB_ID": "legacy", "CF_D1_EXECUTION_DB_ID": "execution",
                           "CF_API_TOKEN": "test", "CF_ACCOUNT_ID": "test", "CF_KV_NAMESPACE_ID": "test"})
        from services import d1_client, kv_client
        d1_client._post = lambda body, timeout=0, database_id=None: {"result": [{"results": [{"n": 0}]}]}
        kv_client._get_remote = lambda key, timeout=0, strict=False: '{"mode": "d1_only"}'
        from services.broker_execution_repository import D1BrokerExecutionRepository
        from services.pg_native_routing import flow_routing_scope, freeze_flow_routing
        with flow_routing_scope(freeze_flow_routing(["execution"])):
            D1BrokerExecutionRepository().daily_side_order_count("2026-11-30", "sell")
        """
    )
    result = _run_isolated_gateway_probe(tmp_path, script)
    assert result.returncode != 0
    assert "ModuleNotFoundError" in result.stderr and "pg_d1_adapter" in result.stderr


def test_shioaji_images_have_closed_local_files_and_no_d1_or_pg_imports(tmp_path: Path) -> None:
    # Audit shioaji-proxy and shioaji-research Dockerfiles with the same clean-layout method.
    for service_dir in ("shioaji-proxy", "shioaji-research"):
        svc_root = ROOT / service_dir
        dockerfile = svc_root / "Dockerfile"
        req_file = svc_root / "requirements.txt"
        copied_py: list[Path] = []
        for line in dockerfile.read_text(encoding="utf-8").splitlines():
            m = re.match(r"^COPY\s+(?:--\S+\s+)*(\S+)\s+(\S+)\s*$", line.strip())
            if m and m.group(1).endswith(".py"):
                src = svc_root / m.group(1)
                assert src.is_file(), f"{service_dir}/Dockerfile copies missing file {m.group(1)}"
                copied_py.append(src)
        assert copied_py, f"{service_dir}/Dockerfile must copy at least one .py file"
        pinned = {
            re.split(r"[\[=<>~!]", line.strip(), maxsplit=1)[0].lower().replace("-", "_")
            for line in req_file.read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.strip().startswith("#")
        }
        # FastAPI pulls in pydantic as a core dependency in shioaji-research.
        allowed_transitive = {"pydantic"} if "fastapi" in pinned else set()
        for py_file in copied_py:
            services, pg_mirror, others = _imports(py_file)
            assert services == set(), f"{service_dir}/{py_file.name} unexpectedly imports services.*: {services}"
            assert pg_mirror == set(), f"{service_dir}/{py_file.name} unexpectedly imports pg_mirror.*: {pg_mirror}"
            third_party = {name for name in others if name not in sys.stdlib_module_names}
            assert "psycopg" not in third_party, f"{service_dir} should not import psycopg"
            missing_reqs = sorted(third_party - pinned - allowed_transitive)
            assert missing_reqs == [], f"{service_dir}/requirements.txt missing {missing_reqs}"
            # Verify AST parses and compiles cleanly inside an isolated layout copy
            iso_dir = tmp_path / service_dir
            iso_dir.mkdir(parents=True, exist_ok=True)
            copied_target = iso_dir / py_file.name
            copied_target.write_bytes(py_file.read_bytes())
            compile(copied_target.read_text(encoding="utf-8"), str(copied_target), "exec")
