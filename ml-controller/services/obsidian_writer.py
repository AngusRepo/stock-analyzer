"""
obsidian_writer.py — Auto-generate Obsidian notes and push to GitHub

Trigger:
  1. Daily post-verify chain after TW 22:00 root → Daily + Trade + Pipeline notes
  2. Weekly Friday 22:30 TW (after audit) → Weekly review note
  3. Manual POST /obsidian/daily or /obsidian/weekly

Flow: D1 query → Jinja2 template → GitHub Git Trees API batch push
"""

import asyncio
import os
import json
import base64
import logging
from datetime import datetime, timezone, timedelta
from typing import Any

import httpx
from jinja2 import Environment, FileSystemLoader

from services.d1_domain_client import D1DataDomain, client_for_domain
from services.model_pool_health import read_model_pool_health_rows
from services.obsidian_position_valuation import hydrate_position_valuations, positions_at_close

logger = logging.getLogger("obsidian")

# ── Config ────────────────────────────────────────────────────────────────────

CF_ACCOUNT_ID = os.environ.get("CF_ACCOUNT_ID", "").strip()
CF_D1_DB_ID   = os.environ.get("CF_D1_DB_ID", "").strip()
CF_API_TOKEN  = os.environ.get("CF_API_TOKEN",   "")
GITHUB_TOKEN  = os.environ.get("GITHUB_TOKEN",   "")
# The only repo this writer commits to. It never writes GITHUB_REPO_MAIN: that is the public
# application repo, where a direct push to main overwrites the hand-kept progress.md and runs CD.
GITHUB_REPO_VAULT = os.environ.get("GITHUB_REPO_VAULT", "")  # e.g. "AngusRepo/stockvision-brain"

D1_API = (
    f"https://api.cloudflare.com/client/v4/accounts/{CF_ACCOUNT_ID}/d1/database/{CF_D1_DB_ID}/query"
    if CF_ACCOUNT_ID and CF_D1_DB_ID
    else ""
)
GITHUB_API = "https://api.github.com"

TEMPLATES_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "templates")

TW_TZ = timezone(timedelta(hours=8))


def _today_tw() -> str:
    return datetime.now(TW_TZ).strftime("%Y-%m-%d")


def _now_tw() -> str:
    return datetime.now(TW_TZ).strftime("%Y-%m-%d %H:%M:%S")


# ── Jinja2 Setup ─────────────────────────────────────────────────────────────

_jinja_env = Environment(
    loader=FileSystemLoader(TEMPLATES_DIR),
    trim_blocks=True,
    lstrip_blocks=True,
    keep_trailing_newline=True,
)


def _render(template_name: str, **kwargs) -> str:
    tpl = _jinja_env.get_template(template_name)
    return tpl.render(**kwargs)


SCORE_V2_WEIGHTS = {
    "mlEdge": 25.0,
    "chipFlow": 25.0,
    "technicalStructure": 25.0,
    "fundamentalQuality": 25.0,
    "newsTheme": 0.0,
}


def _row_value(row: Any, key: str, default: Any = None) -> Any:
    if isinstance(row, dict):
        return row.get(key, default)
    return getattr(row, key, default)


def _score_float(value: Any, fallback: float = 0.0) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return fallback
    return number if number == number and number not in (float("inf"), float("-inf")) else fallback


def _round_score(value: float) -> float:
    return round(float(value) * 10) / 10


def _clamp_score(value: Any, maximum: float) -> float:
    return _round_score(max(0.0, min(float(maximum), _score_float(value))))


def _rescale_score(value: Any, old_max: float, new_max: float) -> float:
    if old_max <= 0:
        return 0.0
    return _clamp_score((_score_float(value) / old_max) * new_max, new_max)


def score_v2_payload(row: Any) -> dict | None:
    payload = _row_value(row, "score_components")
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except (json.JSONDecodeError, TypeError):
            return None
    if not isinstance(payload, dict) or payload.get("version") != "score_v2":
        return None
    return payload if isinstance(payload.get("components"), dict) else None


def score_v2_component(row: Any, key: str) -> float:
    payload = score_v2_payload(row)
    if payload:
        return _clamp_score((payload.get("components") or {}).get(key), SCORE_V2_WEIGHTS.get(key, 100.0))
    if key == "mlEdge":
        return _rescale_score(_row_value(row, "ml_score"), 30.0, SCORE_V2_WEIGHTS[key])
    if key == "chipFlow":
        return _rescale_score(_row_value(row, "chip_score"), 40.0, SCORE_V2_WEIGHTS[key])
    if key == "technicalStructure":
        legacy_tech = _score_float(_row_value(row, "tech_score"))
        legacy_momentum = _score_float(_row_value(row, "momentum_score"))
        return _rescale_score(legacy_tech + legacy_momentum, 50.0, SCORE_V2_WEIGHTS[key])
    return 0.0


def score_v2_total(row: Any) -> float:
    payload = score_v2_payload(row)
    if payload:
        return _clamp_score(payload.get("total"), 100.0)
    return _round_score(sum(score_v2_component(row, key) for key in SCORE_V2_WEIGHTS))


def score_v2_final_score(row: Any) -> float:
    payload = score_v2_payload(row)
    if payload:
        return _clamp_score(payload.get("finalScore", payload.get("total")), 100.0)
    fallback = _row_value(row, "score", _row_value(row, "total_score", None))
    if fallback is not None:
        return _clamp_score(fallback, 100.0)
    return score_v2_total(row)


def score_v2_alpha_adjustment(row: Any) -> float:
    payload = score_v2_payload(row)
    if payload:
        return _round_score(_score_float(payload.get("alphaAdjustment"), score_v2_final_score(row) - score_v2_total(row)))
    return _round_score(score_v2_final_score(row) - score_v2_total(row))


def score_v2_component_pct(row: Any, key: str) -> float:
    total = score_v2_total(row)
    if total <= 0:
        return 0.0
    return round((score_v2_component(row, key) / total) * 1000) / 10


def score_v2_source(row: Any) -> str:
    return "score_v2" if score_v2_payload(row) else "storage_projection"


_jinja_env.globals.update(
    score_v2_component=score_v2_component,
    score_v2_final_score=score_v2_final_score,
    score_v2_total=score_v2_total,
    score_v2_alpha_adjustment=score_v2_alpha_adjustment,
    score_v2_component_pct=score_v2_component_pct,
    score_v2_source=score_v2_source,
)


# The notes read only the Score V2 summary; the stored payload is ~11 KB a row over ~600 rows a day.
DAILY_RECOMMENDATIONS_SQL = """
SELECT symbol, name, sector, signal, confidence, reason, score,
       ml_score, chip_score, tech_score, momentum_score,
       CASE WHEN json_valid(score_components) THEN json_object(
         'version', json_extract(score_components, '$.version'),
         'components', json(json_extract(score_components, '$.components')),
         'total', json_extract(score_components, '$.total'),
         'finalScore', json_extract(score_components, '$.finalScore'),
         'alphaAdjustment', json_extract(score_components, '$.alphaAdjustment')
       ) END AS score_components
  FROM daily_recommendations
 WHERE date=?
 ORDER BY score DESC
"""


def _order_note(order: dict) -> dict:
    note = order.get("note")
    if isinstance(note, str):
        try:
            note = json.loads(note or "{}")
        except json.JSONDecodeError:
            return {}
    return note if isinstance(note, dict) else {}


def _order_tw_date(order: dict) -> str:
    """Taipei trading date of a paper order; created_at is stored in UTC."""
    raw = str(order.get("created_at") or "").replace("T", " ")[:19]
    try:
        created = datetime.strptime(raw, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return ""
    return (created + timedelta(hours=8)).strftime("%Y-%m-%d")


def _calendar_days(start: Any, end: str) -> int:
    try:
        return (datetime.strptime(end, "%Y-%m-%d") - datetime.strptime(str(start)[:10], "%Y-%m-%d")).days
    except ValueError:
        return 0


def _attach_order_plan(order: dict) -> None:
    """Entry/stop/target of an auto_ml buy live in its note, not in paper_orders columns."""
    note = _order_note(order)
    for field, key in (("ml_entry_price", "ml_entry"), ("ml_stop_loss", "ml_stop"), ("ml_target1", "ml_t1")):
        if order.get(field) is None and note.get(key) is not None:
            order[field] = note[key]


# ── D1 Helpers (same pattern as backtest_service.py) ─────────────────────────

async def _d1_query(
    client: httpx.AsyncClient,
    sql: str,
    params: list | None = None,
    *,
    domain: D1DataDomain,
) -> list[dict]:
    del client
    return await asyncio.to_thread(client_for_domain(domain).query, sql, params, 30.0)


async def _push_to_github(
    client: httpx.AsyncClient,
    repo: str,
    files: list[dict],  # [{"path": "Daily/2026-04-07.md", "content": "..."}]
    message: str,
) -> bool:
    """Batch commit multiple files using Git Trees API."""
    if not GITHUB_TOKEN or not repo:
        logger.warning("GITHUB_TOKEN or repo not set, skipping push")
        return False

    headers = {
        "Authorization": f"Bearer {GITHUB_TOKEN}",
        "Accept": "application/vnd.github.v3+json",
    }
    base_url = f"{GITHUB_API}/repos/{repo}"

    try:
        # 1. Get latest commit SHA
        ref_resp = await client.get(f"{base_url}/git/ref/heads/main", headers=headers, timeout=15)
        if ref_resp.status_code != 200:
            logger.error(f"GitHub get ref failed: {ref_resp.status_code} {ref_resp.text[:200]}")
            return False
        latest_sha = ref_resp.json()["object"]["sha"]

        # 1b. Get the tree SHA from the commit (Trees API needs tree SHA, not commit SHA)
        commit_resp = await client.get(f"{base_url}/git/commits/{latest_sha}", headers=headers, timeout=15)
        if commit_resp.status_code != 200:
            logger.error(f"GitHub get commit failed: {commit_resp.status_code} {commit_resp.text[:200]}")
            return False
        base_tree_sha = commit_resp.json()["tree"]["sha"]

        # 2. Create tree with all files
        tree_items = []
        for f in files:
            tree_items.append({
                "path": f["path"],
                "mode": "100644",
                "type": "blob",
                "content": f["content"],
            })

        tree_resp = await client.post(
            f"{base_url}/git/trees",
            headers=headers, timeout=30,
            json={"base_tree": base_tree_sha, "tree": tree_items},
        )
        if tree_resp.status_code not in (200, 201):
            logger.error(f"GitHub create tree failed: {tree_resp.status_code} {tree_resp.text[:200]}")
            return False
        tree_sha = tree_resp.json()["sha"]

        # 3. Create commit
        commit_resp = await client.post(
            f"{base_url}/git/commits",
            headers=headers, timeout=15,
            json={"message": message, "tree": tree_sha, "parents": [latest_sha]},
        )
        if commit_resp.status_code not in (200, 201):
            logger.error(f"GitHub create commit failed: {commit_resp.status_code}")
            return False
        commit_sha = commit_resp.json()["sha"]

        # 4. Update ref
        update_resp = await client.patch(
            f"{base_url}/git/refs/heads/main",
            headers=headers, timeout=15,
            json={"sha": commit_sha},
        )
        if update_resp.status_code != 200:
            logger.error(f"GitHub update ref failed: {update_resp.status_code}")
            return False

        logger.info(f"Pushed {len(files)} files to {repo} ({commit_sha[:7]})")
        return True

    except Exception as e:
        logger.error(f"GitHub push error: {e}")
        return False


# ── ObsidianWriter ───────────────────────────────────────────────────────────

class ObsidianWriter:

    async def generate_daily(self, date: str = None) -> dict:
        """Generate Daily + Trade + Pipeline notes, push to GitHub, sync progress.md."""
        date = date or _today_tw()
        if not GITHUB_TOKEN or not GITHUB_REPO_VAULT:
            raise RuntimeError("obsidian_github_configuration_missing")
        logger.info(f"[Obsidian] Generating daily notes for {date}")

        async with httpx.AsyncClient() as client:
            # Independent reads overlap, with at most three D1 requests.
            semaphore = asyncio.Semaphore(3)
            async def read(sql, params=None, *, domain):
                async with semaphore:
                    return await _d1_query(client, sql, params, domain=domain)
            # The post-verify chain writes date's note in the next session's post-close window, so
            # every read is pinned to date: market_risk and orders by date, positions rolled back
            # to date's close through the orders placed after it.
            risk_rows, recommendations, snapshot_rows, orders_since, positions, decisions = await asyncio.gather(
                read("SELECT * FROM market_risk WHERE date<=? ORDER BY date DESC LIMIT 1", [date], domain=D1DataDomain.CORE),
                read(DAILY_RECOMMENDATIONS_SQL, [date], domain=D1DataDomain.CORE),
                read("SELECT * FROM paper_daily_snapshots WHERE account_id=1 AND date=? LIMIT 1", [date], domain=D1DataDomain.PAPER),
                read("SELECT * FROM paper_orders WHERE account_id=1 AND created_at>=datetime(?, '-8 hours') ORDER BY created_at, id", [date], domain=D1DataDomain.PAPER),
                read("SELECT symbol, name, shares, avg_cost, entry_price FROM paper_positions WHERE account_id=1 AND shares>0 ORDER BY symbol", domain=D1DataDomain.PAPER),
                read("SELECT * FROM decision_logs WHERE date=? ORDER BY total_score DESC", [date], domain=D1DataDomain.PAPER),
            )
            risk = risk_rows[0] if risk_rows else {}
            snapshot = snapshot_rows[0] if snapshot_rows else {}
            orders = [order for order in orders_since if _order_tw_date(order) == date]
            later_orders = [order for order in orders_since if _order_tw_date(order) > date]
            positions = positions_at_close(positions, later_orders)
            for order in orders:
                _attach_order_plan(order)
            positions = await hydrate_position_valuations(
                _d1_query, client, positions, as_of_date=date,
                core_domain=D1DataDomain.CORE, market_domain=D1DataDomain.MARKET,
            )
            t2_buys = [order for order in orders if order.get("side") == "buy" and order.get("source") == "auto_ml"]

            # ── Generate Daily note ──
            daily_content = _render("daily.md.j2",
                date=date,
                risk=risk,
                recommendations=recommendations,
                snapshot=snapshot,
                orders=orders,
                positions=positions,
                t2_buys=t2_buys,
                generated_at=_now_tw(),
            )

            files = [{"path": f"Daily/{date}.md", "content": daily_content}]

            # ── Generate Trade notes ──
            decision_map = {d.get("symbol", ""): d for d in decisions}
            trade_paths: set[str] = set()
            for order in orders:
                sym = order.get("symbol", "")
                decision = decision_map.get(sym, {})
                side = order.get("side", "buy")

                # For sells, calculate hold days and P&L
                hold_days = 0
                realized_pnl = 0
                realized_pnl_pct = 0
                exit_reason = ""
                if side == "sell":
                    try:
                        note = _order_note(order)
                        entry_price = note.get("entry_price", order.get("price", 0))
                        # Paper sells record the fee-inclusive outcome; recompute only for older notes.
                        realized_pnl = note.get("realized_pnl")
                        if realized_pnl is None:
                            realized_pnl = (order["price"] - entry_price) * order.get("shares", 0)
                        realized_pnl_pct = note.get("realized_pnl_pct")
                        if realized_pnl_pct is None:
                            realized_pnl_pct = ((order["price"] - entry_price) / entry_price * 100) if entry_price > 0 else 0
                        exit_reason = note.get("exit_reason") or note.get("reason") or ""
                        hold_days = note.get("hold_days")
                        if hold_days is None:
                            hold_days = _calendar_days(note.get("entry_date"), date)
                    except (TypeError, ValueError, KeyError):
                        pass

                trade_content = _render("trade.md.j2",
                    date=date,
                    order=order,
                    decision=decision,
                    hold_days=hold_days,
                    realized_pnl=realized_pnl,
                    realized_pnl_pct=realized_pnl_pct,
                    exit_reason=exit_reason,
                )
                # Split fills give one symbol several orders a day; a Git tree takes each path once.
                path = f"Trades/{side.upper()}-{sym}-{date}.md"
                if path in trade_paths:
                    path = f"Trades/{side.upper()}-{sym}-{date}-{order.get('id')}.md"
                trade_paths.add(path)
                files.append({"path": path, "content": trade_content})

            # ── Generate Pipeline note ──
            pipeline_content = _render("pipeline.md.j2",
                date=date,
                recommendations=recommendations,
                t2_buys=t2_buys,
            )
            files.append({"path": f"Pipeline/{date}.md", "content": pipeline_content})

            # One vault commit includes the notes and Current-State; avoid
            # two sequential Git Trees round trips to the same branch.
            pushed = await self._sync_progress(client, date, risk, snapshot, recommendations,
                positions, orders, t2_buys, daily_files=files)
            vault_ok, progress_ok = pushed['vault'], pushed['progress']
            if not vault_ok or not progress_ok:
                raise RuntimeError("obsidian_github_sync_incomplete")

            return {
                "status": "ok",
                "date": date,
                "files_generated": len(files),
                "vault_pushed": vault_ok,
                "progress_synced": progress_ok,
                "details": [f["path"] for f in files],
            }

    async def generate_weekly(self, date: str = None) -> dict:
        """Generate Weekly Review note from audit data."""
        date = date or _today_tw()
        logger.info(f"[Obsidian] Generating weekly review for {date}")

        async with httpx.AsyncClient() as client:
            # Find the audit report for this week
            audit = (await _d1_query(client,
                "SELECT * FROM weekly_audit_reports ORDER BY report_date DESC LIMIT 1", domain=D1DataDomain.OPS)) or [{}]
            audit = audit[0] if audit else {}

            # Parse JSON fields
            def safe_json(s):
                if not s:
                    return {}
                try:
                    return json.loads(s) if isinstance(s, str) else s
                except (json.JSONDecodeError, TypeError):
                    return {}

            l1 = safe_json(audit.get("l1_json"))
            l2 = safe_json(audit.get("l2_json"))
            l3 = safe_json(audit.get("l3_json"))

            # Get week dates
            dt = datetime.strptime(date, "%Y-%m-%d")
            week_start = (dt - timedelta(days=dt.weekday())).strftime("%Y-%m-%d")
            week_end = (dt - timedelta(days=dt.weekday()) + timedelta(days=4)).strftime("%Y-%m-%d")
            week_number = dt.isocalendar()[1]

            # Model health: model_pool.json is the V2 source of truth.
            models = read_model_pool_health_rows()
            degraded = [
                m for m in models
                if m.get("lifecycle_status") in ("degraded", "retired")
                or ((m.get("ic_4w_avg") is not None) and m.get("ic_4w_avg") < 0)
            ]

            # Weekly trades
            trades = await _d1_query(client,
                "SELECT side, symbol, signal, price, shares, created_at FROM paper_orders "
                "WHERE account_id=1 AND DATE(created_at, '+8 hours') >= ? AND DATE(created_at, '+8 hours') <= ? ORDER BY created_at",
                [week_start, week_end], domain=D1DataDomain.PAPER)

            weekly_content = _render("weekly_review.md.j2",
                week_start=week_start,
                week_end=week_end,
                week_number=week_number,
                weekly_return=l1.get("weekly_return", "N/A"),
                buy_count=l1.get("total_buys", 0),
                sell_count=l1.get("total_sells", 0),
                win_rate=l1.get("win_rate", 0),
                profit_factor=l1.get("profit_factor", "N/A"),
                mdd=l1.get("max_drawdown", 0),
                sharpe=l1.get("sharpe_30d", "N/A"),
                sortino=l1.get("sortino_30d", "N/A"),
                calmar=l1.get("calmar", "N/A"),
                bot_week=l1.get("bot_week_return"),
                bm_week=l1.get("benchmark_week_return"),
                bot_month=l1.get("bot_month_return"),
                bm_month=l1.get("benchmark_month_return"),
                trades=[{
                    "date": t.get("created_at", "")[:10],
                    "side": t.get("side", ""),
                    "symbol": t.get("symbol", ""),
                    "signal": t.get("signal", ""),
                    "score": 0,
                    "pnl": "—",
                } for t in trades],
                factor_attribution=l2.get("factor_attribution", []),
                models=models,
                degraded_models=degraded,
                ai_diagnosis=safe_json(audit.get("ai_diagnosis")) if isinstance(audit.get("ai_diagnosis"), str) else audit.get("ai_diagnosis", ""),
            )

            files = [{"path": f"Audits/Weekly/{dt.strftime('%Y')}-W{week_number:02d}.md", "content": weekly_content}]
            vault_ok = await _push_to_github(client, GITHUB_REPO_VAULT, files, f"auto: weekly W{week_number}")

            return {
                "status": "ok",
                "week": f"W{week_number}",
                "vault_pushed": vault_ok,
            }

    async def _sync_progress(
        self, client: httpx.AsyncClient,
        date: str, risk: dict, snapshot: dict,
        recommendations: list, positions: list, orders: list, t2_buys: list,
        *, daily_files: list | None = None,
    ) -> dict:
        """Compress daily data into the vault's Current-State.md, committed with the daily notes."""
        buy_orders = [o for o in orders if o.get("side") == "buy"]
        sell_orders = [o for o in orders if o.get("side") == "sell"]
        ml_buys = [r for r in recommendations if r.get("signal") in ("BUY", "STRONG_BUY")]

        # Get degraded models from the V2 model pool owner.
        degraded_str = "None"
        try:
            models = [
                m for m in await asyncio.to_thread(read_model_pool_health_rows)
                if m.get("lifecycle_status") in ("degraded", "retired")
                or ((m.get("ic_4w_avg") is not None) and m.get("ic_4w_avg") < 0)
            ]
            if models:
                degraded_str = ", ".join(
                    f"{m['model_name']}(IC={m.get('ic_4w_avg', 'N/A')})"
                    for m in models
                )
        except Exception:
            pass

        total_value = snapshot.get("total_value", 0)
        initial_cash = 1_000_000  # default
        total_return = ((total_value - initial_cash) / initial_cash * 100) if total_value > 0 and initial_cash > 0 else 0

        progress_content = _render("progress.md.j2",
            date=date,
            total_value=total_value,
            total_return=total_return,
            cash=snapshot.get("cash", 0),
            positions_count=len(positions),
            positions=positions,
            mdd=(snapshot.get("max_drawdown_to_date", 0) or 0) * 100,
            sharpe=snapshot.get("sharpe_30d", "N/A"),
            screener_count=len(recommendations),
            ml_buy_count=len(ml_buys),
            t2_count=len(t2_buys),
            buy_count=len(buy_orders),
            sell_count=len(sell_orders),
            degraded_models=degraded_str,
            optuna_version="latest",
            worker_version="latest",
            action_items=[],
        )

        # Current-State.md in the vault is the progress summary; nothing is pushed to the application repo.
        vault_files = [*(daily_files or []), {"path": "Current-State.md", "content": progress_content}]
        pushed = await _push_to_github(client, GITHUB_REPO_VAULT, vault_files, f"auto: daily {date}")
        return {"vault": pushed, "progress": pushed}
