"""PR #981 r2 review: rollback and changelog defects that need a real PG16 (CLOUDSQL_TEST_PG_DSN)."""

from __future__ import annotations

import io
import json
import os
import shutil
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any, Iterator

import pytest

HERE = Path(__file__).resolve().parent
for p in (HERE, HERE.parent):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

import p5_common as common  # noqa: E402
import p5_export_import as export_import  # noqa: E402
import p5_freeze_writes as freeze_writes  # noqa: E402
import p5_pg_to_d1_backfill as backfill  # noqa: E402
import test_p5_cutover_rollback_live as base  # noqa: E402

psycopg = pytest.importorskip("psycopg")
T0 = "2027-01-09T02:00:00Z"
STOCK = "insert into core.stocks(id,symbol,name,market,added_at,updated_at) values "


def q(sql: str, *args: Any) -> list[tuple[Any, ...]] | None:
    with psycopg.connect(os.environ["CLOUDSQL_TEST_PG_DSN"], autocommit=True) as conn:
        cur = conn.execute(sql, args or None)
        return cur.fetchall() if cur.description else None


@pytest.fixture(scope="module")
def imported(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    dsn = base._require_live_pg_dsn()
    root = tmp_path_factory.mktemp("p5r2")
    base._seed_6_domain_sqlite_dbs(root / "d1")
    freeze = freeze_writes.run_freeze_writes(apply=True, scheduler_state_file=root / "s.json", sqlite_dir=root / "d1")
    export_import.run_export_import(
        apply=True,
        work_dir=root / "w",
        sqlite_dir=root / "d1",
        pg_dsn=dsn,
        deny_periods=[{"startDate": "2027-01-02", "endDate": "2027-01-11"}],
    )
    return {"root": root, "dsn": dsn, "freeze": freeze}


@pytest.fixture()
def d1(imported: dict[str, Any], tmp_path: Path) -> Iterator[Path]:
    """A D1 copy equal to PG, with an empty changelog; PG goes back to the imported rows afterwards."""
    shutil.copytree(imported["root"] / "d1", tmp_path / "d1")
    q("truncate sv_compat.p5_cutover_changelog_v1")
    yield tmp_path / "d1"
    q("delete from core.stocks where id >= 900")
    q("delete from ops.screener_funnel_items where id >= 7000")
    q("delete from ops.screener_funnel_runs where run_id = 'r-new'")
    q("delete from market.theme_signals where id >= 100000")
    q("update paper.paper_accounts set cash = 1000000 where id = 1")


def _run(imported: dict[str, Any], d1: Path, **kw: Any) -> dict[str, Any]:
    if "d1_backend" not in kw:
        kw["sqlite_dir"] = d1
    return backfill.run_pg_to_d1_backfill(t0_utc=T0, pg_dsn=imported["dsn"], apply=True, **kw)


def _d1(d1: Path, domain: str, sql: str) -> Any:
    conn = sqlite3.connect(d1 / f"{domain}.sqlite")
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


class _FakeD1Rest:
    """The D1 HTTP endpoint backed by local SQLite with foreign keys on, as D1 runs."""

    def __init__(self, d1: Path) -> None:
        self.d1, self.calls, self.conns = d1, 0, {}

    def __call__(self, req: Any, timeout: int = 0) -> Any:
        self.calls += 1
        domain = req.full_url.split("/database/")[1].split("/")[0]
        if domain not in self.conns:
            conn = sqlite3.connect(self.d1 / f"{domain}.sqlite", isolation_level=None)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys = ON")
            self.conns[domain] = conn
        body = json.loads(req.data)
        out = [
            {"success": True, "results": [dict(r) for r in self.conns[domain].execute(s["sql"], s["params"])]}
            for s in body.get("batch", [body])
        ]
        resp = io.BytesIO(json.dumps({"success": True, "result": out}).encode())
        return resp

    def writer(self) -> backfill.D1RestBatchWriter:
        return backfill.D1RestBatchWriter(
            account_id="a" * 32,
            api_token="t",
            database_ids={d: d for d in common.CUTOVER_DOMAIN_ORDER},
            opener=self,
            min_request_interval_sec=0.0,
        )


def test_rest_rollback_uses_batched_requests_and_reads_back(imported: dict[str, Any], d1: Path) -> None:
    q(
        "insert into market.theme_signals (id,date,concept,source,score,generated_at,created_at) "
        "select 200000+g,'2027-01-09','R'||g,'news',0.5,'x','x' from generate_series(1,1000) g"
    )
    rest = _FakeD1Rest(d1)
    rec = _run(imported, d1, d1_backend=rest.writer(), freeze_receipt=imported["freeze"])
    assert rec["rows_verified_after_write"] == 1000
    assert rest.calls <= 60, "one request per key cannot finish 50,000 keys inside 30 minutes"
    assert _d1(d1, "market", "select count(*) from theme_signals where id > 200000") == [(1000,)]
    assert rec["unrecorded_diff_check"] == "two_phase_pre_flip" and rec["d1_drift_check"] == "not_run"
    assert rec["unrecorded_diff_verification_modes"]["paper"]["paper_orders"] == "full_table_pre_flip"
    assert rec["unrecorded_diff_verification_modes"]["execution"]["risk_audit_log"] == "full_table_pre_flip"
    assert rec["unrecorded_diff_verification_modes"]["market"]["theme_signals"] == "count_and_recent_5_trading_days_hash_pre_flip"


def test_new_parent_and_child_rows_go_back_with_foreign_keys_on(imported: dict[str, Any], d1: Path) -> None:
    q(
        "insert into ops.screener_funnel_runs(run_id,date,status,universe_count,created_at) "
        "values('r-new','2027-01-11','success',1,'x')"
    )
    q(
        "insert into ops.screener_funnel_items(id,run_id,date,symbol,name,stage,decision,reason_code,evidence,created_at) "
        "values(7001,'r-new','2027-01-11','2330','x','final','pass','ok','{}','x')"
    )
    _run(imported, d1)
    assert _d1(d1, "ops", "select run_id from screener_funnel_items where id = 7001") == [("r-new",)]


def test_backend_that_drops_writes_is_caught_before_routing_moves(imported: dict[str, Any], d1: Path) -> None:
    class Dropping(backfill.SqliteD1BatchWriter):
        def execute_batch(self, domain: str, statements: Any) -> dict[str, Any]:
            return {"batches": 1, "statements": len(statements)}

    q("update paper.paper_accounts set cash = 111 where id = 1")
    with pytest.raises(backfill.ReconciliationMismatchError, match="d1_readback_mismatch"):
        _run(imported, d1, d1_backend=Dropping(d1))


def test_same_checkpoint_does_not_hide_a_later_change(imported: dict[str, Any], d1: Path, tmp_path: Path) -> None:
    ckpt = tmp_path / "ck.json"
    for cash in (111, 222):
        q("update paper.paper_accounts set cash = %s where id = 1", cash)
        _run(imported, d1, checkpoint_file=ckpt)
        assert _d1(d1, "paper", "select cash from paper_accounts where id = 1") == [(cash,)]


def test_unique_value_moving_between_rows_goes_back(imported: dict[str, Any], d1: Path) -> None:
    q(STOCK + "(900,'OLD','a','TWSE','x','x')")
    _run(imported, d1)
    q("truncate sv_compat.p5_cutover_changelog_v1")
    q("update core.stocks set symbol = 'NEW' where id = 900")
    q(STOCK + "(901,'OLD','a','TWSE','x','x')")
    q("update core.stocks set name = 'z' where id = 900")
    _run(imported, d1)
    assert _d1(d1, "core", "select id, symbol from stocks where id >= 900 order by id") == [(900, "NEW"), (901, "OLD")]


def test_changelog_records_key_change_upsert_copy_and_delete(imported: dict[str, Any], d1: Path) -> None:
    def log() -> set[tuple[str, int]]:
        rows = q("select action, pk_rows::text from sv_compat.p5_cutover_changelog_v1 order by seq") or []
        q("truncate sv_compat.p5_cutover_changelog_v1")
        return {(a, i) for a, t in rows for i in (900, 901, 902, 903) if str(i) in t}

    q(STOCK + "(900,'A','a','TWSE','x','x')")
    assert {i for _, i in log()} == {900}
    q("update core.stocks set id = 901 where id = 900")
    changed = log()
    assert ("DELETE", 900) in changed and 901 in {i for a, i in changed if a != "DELETE"}
    q(STOCK + "(901,'A','b','TWSE','x','x'),(902,'B','b','TWSE','x','x') on conflict(id) do update set name = excluded.name")
    assert {i for _, i in log()} == {901, 902}
    with psycopg.connect(imported["dsn"]) as conn, conn.cursor() as cur:
        with cur.copy("copy core.stocks(id,symbol,name,market,added_at,updated_at) from stdin") as cp:
            cp.write("903\tC\tc\tTWSE\tx\tx\n")
    assert {i for _, i in log()} == {903}
    q("delete from core.stocks where id >= 900")
    assert log() == {("DELETE", 901), ("DELETE", 902), ("DELETE", 903)}


def test_update_trigger_cost_grows_linearly(imported: dict[str, Any], d1: Path) -> None:
    def seconds(rows: int) -> float:
        q("delete from market.theme_signals where id >= 100000")
        q(
            "insert into market.theme_signals (id,date,concept,source,score,generated_at,created_at) "
            "select 100000+g,'2027-01-09','Q'||g,'news',0.5,'x','x' from generate_series(1,%s) g",
            rows,
        )
        start = time.perf_counter()
        q("update market.theme_signals set score = score + 0.01 where id >= 100000")
        return time.perf_counter() - start

    small, large = seconds(2000), seconds(16000)
    assert large < small * 8 * 4, f"8x rows took {large / small:.0f}x time"

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
