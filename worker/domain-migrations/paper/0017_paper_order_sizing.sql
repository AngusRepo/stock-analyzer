-- Live intake denominator (R33-NEW-37 §2, Wei 10/29 option A; Card #879 PR-N):
-- the portfolio value each auto_ml buy was sized against (sizingAuthorization.portfolioValue).
-- Written once per buy, after Paper's own writes; Paper never reads it and a failed write never blocks Paper.
-- Duplicate inserts are ignored by the writer's ON CONFLICT(order_id) DO NOTHING clause;
-- the SQLite-only BEFORE INSERT ignore trigger is intentionally omitted (SPEC §5 / PG-ready).
CREATE TABLE IF NOT EXISTS paper_order_sizing_v1 (
  order_id INTEGER PRIMARY KEY,
  portfolio_value REAL NOT NULL CHECK (portfolio_value > 0),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TRIGGER IF NOT EXISTS paper_order_sizing_v1_no_update
BEFORE UPDATE ON paper_order_sizing_v1
BEGIN
  SELECT RAISE(ABORT, 'paper_order_sizing_v1_append_only');
END;

CREATE TRIGGER IF NOT EXISTS paper_order_sizing_v1_no_delete
BEFORE DELETE ON paper_order_sizing_v1
BEGIN
  SELECT RAISE(ABORT, 'paper_order_sizing_v1_append_only');
END;
