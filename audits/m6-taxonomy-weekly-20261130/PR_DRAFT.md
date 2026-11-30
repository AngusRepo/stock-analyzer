# feat(taxonomy): weekly FinLab industry owner refresh projected onto stocks.sector (M6, closes Q03)

## Why
The FinLab industry owner `finlab_taxonomy_tags` has not been written since 2026-09-02: the daily FinLab lanes never carry `security_master` / `taxonomy_expansion`, and no scheduler job refreshes the taxonomy or runs `sync-industries`. Stocks listed after 9/2 (3718 on 9/3, 7934 on 9/10) therefore keep `stocks.sector` NULL, which drops them into the `UNKNOWN` bucket of the paper sector cap and out of every L4 sector group.

The 11/21 FinLab capture already classifies both (`security_categories`: 3718 = 光電業, 7934 = 綠能環保). Replaying the owner refresh from that capture against prod core stocks leaves only NVDA (US, manual) without an owner industry among the 2,585 listed stocks. The Q03 basic-info fallback (t1103/q03) would have filled 0 of them, because its candidates come from the same capture as the owner, and it would have added a second sector source. Q03 is therefore closed in favour of this job (Wei, 11/30).

## What
- **New task `finlab-taxonomy-refresh`** (Worker → controller `/finlab/backfill/run` → Modal):
  - Lanes are fixed in code: `security_master,taxonomy_expansion`.
  - Canonical datasets are exactly `finlab_taxonomy_tags`. This is never `stocks`, which keeps its staged allowlist apply.
  - No `canonical_limit_per_dataset` is sent, so the write is a full snapshot under the Q02 prune guard.
  - The run has its own `callback_task`. Its run id `finlab-v4-taxonomy-weekly-*` contains neither `-3y-` nor `-daily-`, so it never touches the daily FinLab head, fence, completion outbox or sequence refresh.
- **Callback.** On success, `completeFinLabTaxonomyRefresh` runs `syncFinLabIndustryProjection` before the run is logged, and the projection counts are added to the summary. A projection failure logs the run as an error. A failed refresh does not project.
- **Modal / controller.** New `post_writebacks` flag, default true, so the daily run is unchanged. The taxonomy run sends false, which skips the macro-context and external-evidence writebacks. Without it, a Sunday `run_date` would write a non-trading day's external evidence, and a macro failure would mark the run as an error.
- **Scheduler.**
  - New entry in `infra/gcp-scheduler-jobs.json`, Sunday 07:00 TW (`0 23 * * 6` UTC), **created PAUSED** until the Q01 one-off refresh is read back.
  - Registered in the policy (maintenance), status, run-log names, sync-required tasks, and the dependency map (`keep_scheduler`, Chinese suggestion included).
  - Governance counts bumped.

## Tests
- `worker/src/lib/finlabTaxonomyRefresh.test.ts` (7):
  - The request body: fixed lanes and datasets, the archive env ignored, no limit, its own callback, the run id shape.
  - Dispatch: triggered, an HTML 5xx reported as a plain failure, and dispatch disabled.
  - Projection:
    - A new listing with sector NULL takes its owner industry.
    - An already-classified stock is left untouched.
    - A stock with no owner industry stays NULL.
    - An empty owner is an error with no writes.
  - Scheduler callback route: a successful callback projects and logs; a failed one leaves `stocks.sector` alone and never touches the daily FinLab head.
- `ml-controller/tests/test_finlab_modal_backfill_contract.py` (+2): the Modal skip block; the controller forwards `post_writebacks` (false for taxonomy, true by default).
- Worker suite (the equivalent of `ci/run_suite.sh worker`): see the verification section below. Main baseline decd9bfb: 2,787 tests, 0 failed; both tsc configs clean.
- Controller `tests/test_finlab*.py` + `test_release_tools.py`: 653 passed, 1 failed. The failure, `test_finlab_sealed_producer.py::test_true_producer_then_root_reader_preserves_raw_identity`, fails the same way on main (local environment), so it predates this change.

## Release
- **Identity:** none of the changed files are in `native_identity_inputs` or `strategy_nav_source_release.json`. Reuse, no re-pin.
- **Deploy (M1-c, each step needs Wei's go):**
  1. Worker, controller and Modal deploy.
  2. Scheduler sync, which creates the job PAUSED.
  3. Q01: trigger `finlab-taxonomy-refresh` once by hand and read back:
     - The prune-guard receipt.
     - `as_of_date` of the owner rows.
     - 3718 / 7934 `stocks.sector`.
     - The 28 ETFs whose sector moves from 其他證券 to foreign_etf / fixed_income_etf / etc.
  4. Enable the job.
- **Deploy order matters:** the controller request model and older Modal builds silently ignore an unknown `post_writebacks`. Neither enable the job nor trigger it by hand until the controller and Modal releases are both read back. Otherwise the run writes the macro context and a Sunday external evidence the way the daily run does.
- **Manual trigger:** never during the daily FinLab window. Modal `max_containers=1` would queue the daily call behind it, and the watchdog could then cancel and resend that daily call.
- **Independent review (read-only subagent):** no blocking bug. Display-only nits are left as they are:
  - The latest `finlab_backfill_runs` row shows the taxonomy run until Monday's daily run.
  - There is no Chinese name or chain-board entry for the task.
  - The task is not gated by storage admission.
  - There is no watchdog for a hard Modal crash.
- **Overlap:** no shared files with `claude/paper-exec-fill-gap-9b3f3b` or `claude/risk-e-single-owner-d860f1`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
