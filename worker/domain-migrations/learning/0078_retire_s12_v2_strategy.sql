-- S12 cleanup (Wei 2026-12-02): S12 has not traded since 2026-07 and the Worker no longer hydrates its
-- intraday snapshot evidence or replay rewards, so the v2 candidate can only log NOT_APPLICABLE rows
-- (847 decision_log + 847 label-matrix rows per night). Retire it the way legacy migration 0098 retired
-- v1: listStrategySpecsForLearning skips retired specs, so the nightly grid drops from 26 to 25. The row
-- stays for historical lineage. Run outside the post-market chain (before TW 21:00 evening-chain) so a
-- screener and its decision-log prefill never see different strategy counts.
UPDATE strategy_spec_registry
   SET status = 'retired',
       owner = 'retired',
       owner_type = 'retired',
       promotion_status = 'retired',
       thesis = 'S12 retired 2026-12-02: no live S12 execution, evidence or reward owner, retained only for historical lineage.',
       updated_at = CURRENT_TIMESTAMP
 WHERE strategy_id = 'stock_tech_s12_multitimeframe_smc_reclaim_v2'
   AND status <> 'retired';
