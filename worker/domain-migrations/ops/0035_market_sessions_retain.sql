-- Card #874 (#733 HMM v4 shadow): retain market_trading_sessions in hot D1 instead of
-- 730-day hot-window deletion (R2 ten-year cold archive via retentionArchiveOnly continues).
UPDATE data_retention_policies
SET action = 'retain',
    version = version + 1,
    approved_reason = 'Card #874 (#733 HMM v4): retain observed exchange sessions from 2020-05-04 onward in hot D1 while keeping ten-year R2 cold archive',
    updated_at = CURRENT_TIMESTAMP
WHERE policy_id = 'market_sessions_hot_v1'
  AND action = 'archive_delete';
