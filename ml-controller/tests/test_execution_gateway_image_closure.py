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


def _imports(path: Path) -> tuple[set[str], set[str]]:
    """Return (services modules, other top-level modules) imported anywhere in the file."""
    services: set[str] = set()
    others: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.startswith("services."):
                    services.add(alias.name.split(".")[1])
                elif alias.name != "services":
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
            elif node.module != "__future__":
                others.add(node.module.split(".")[0])
    return services, others


def _closure() -> tuple[set[str], set[str]]:
    seen: set[str] = set()
    third_party: set[str] = set()
    pending = [ENTRYPOINT, CONTROLLER / "services" / "__init__.py"]
    while pending:
        services, others = _imports(pending.pop())
        third_party |= {name for name in others if name not in sys.stdlib_module_names}
        for name in services - seen:
            seen.add(name)
            source = CONTROLLER / "services" / f"{name}.py"
            assert source.is_file(), f"services.{name} imported by the gateway does not exist"
            pending.append(source)
    return seen, third_party


def test_gateway_image_copies_every_reachable_services_module() -> None:
    copied = _image_files()
    services, _ = _closure()
    assert "execution_gateway_app.py" in copied
    assert "services/__init__.py" in copied
    missing = sorted(f"services/{name}.py" for name in services if f"services/{name}.py" not in copied)
    assert missing == [], f"Dockerfile.execution-gateway must COPY {missing}"


def test_gateway_third_party_imports_are_pinned_in_gateway_requirements() -> None:
    pinned = {
        re.split(r"[\[=<>~!]", line.strip(), maxsplit=1)[0].lower().replace("-", "_")
        for line in REQUIREMENTS.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    }
    _, third_party = _closure()
    assert sorted(third_party - pinned) == []


def test_gateway_control_plane_reads_import_inside_image_layout(tmp_path: Path) -> None:
    # Rebuild the image's /app layout from the Dockerfile allowlist and run the
    # two control-plane reads the shadow and live-submit services perform.
    for relative in _image_files():
        target = tmp_path / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((CONTROLLER / relative).read_bytes())
    script = textwrap.dedent(
        """
        import os, sys
        sys.path.insert(0, sys.argv[1])
        os.environ.update({"CF_D1_DB_ID": "legacy", "CF_D1_EXECUTION_DB_ID": "execution",
                           "CF_API_TOKEN": "test", "CF_ACCOUNT_ID": "test", "CF_KV_NAMESPACE_ID": "test"})
        from services import d1_client, kv_client
        d1_client._post = lambda body, timeout=0, database_id=None: {"result": [{"results": [{"n": 0}]}]}
        kv_client._get_remote = lambda key, timeout=0, strict=False: (
            '{"mode": "d1_only"}' if key == "db:routing:v1:execution" else '{"system": {}}'
        )
        from services.broker_execution_repository import D1BrokerExecutionRepository
        from services.pg_native_routing import flow_routing_scope, freeze_flow_routing
        with flow_routing_scope(freeze_flow_routing(["execution"])):
            assert D1BrokerExecutionRepository().daily_side_order_count("2026-11-30", "sell") == 0
        from services.finlab_execution_shadow_service import _default_risk_loader
        assert _default_risk_loader() == {"system": {}}
        print("ok")
        """
    )
    result = subprocess.run(
        [sys.executable, "-I", "-c", script, str(tmp_path)],
        capture_output=True, text=True, cwd=tmp_path, timeout=60,
        # Minimal env: the runner's D1 routing / mining flags must not leak into the image layout.
        env={"PATH": os.environ.get("PATH", ""), "MULTI_D1_ACTIVE_DOMAINS": "execution"},
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "ok"


def test_gateway_image_copies_pg_sql_registry_data_file():
    """The adapter silently runs with an empty registry when this file is absent, so the import closure cannot catch it."""
    dockerfile = (ROOT / "Dockerfile.execution-gateway").read_text(encoding="utf-8")
    name = "services/generated/pg_sql_registry.json"
    assert (ROOT / "ml-controller" / name).is_file()
    assert re.search(rf"^COPY .*ml-controller/{re.escape(name)} /app/{re.escape(name)}$", dockerfile, re.M)
