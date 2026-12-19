# StockVision

Taiwan equity quantitative analysis and paper-trading platform.

## Layout

- `worker/` — Cloudflare Worker API, D1 migrations (`worker/migrations/`), cron/watchdog handlers, monitoring Worker (`wrangler.monitoring.toml`)
- `frontend/` — React / TypeScript / Vite UI (Cloudflare Pages)
- `ml-controller/` — Cloud Run FastAPI orchestrator, execution gateway, L4 allocation & walk-forward lifecycle
- `ml-service/` — Modal GPU/CPU ML training & inference service
- `shioaji-proxy/` & `shioaji-research/` — Broker execution & market-data services
- `tools/` & `scripts/` — Release tooling, static guards (`tools/modal_adhoc_lint.py`, `tools/risk_config_owned_fields.py`), verification harnesses
- `ci/` — CI test runner (`ci/run_suite.sh`) and deterministic repo hygiene linter (`ci/check_repo_hygiene.py`)
- `config/kv/` — KV config manifest (values live in private GCS; never committed here)
- `infra/` — Cloud Scheduler manifest & Grafana dashboard generator

## Verification & Agent Workflow

- Agent boundaries, gotchas, and domain runbook links: [AGENTS.md](AGENTS.md)
- CI gate (base-vs-head diff across `worker`, `controller-1..6`, `frontend`, `service`, `shioaji`, `hygiene`): `.github/workflows/ci.yml`
- Repo hygiene check: `python3 ci/check_repo_hygiene.py`
