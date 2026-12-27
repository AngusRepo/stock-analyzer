"""Bind publication to original verified family journals, not a return gate."""
from services.paired_nav_journal import encode


def journal_frontier_guard(nav):
    # Called only with the original read_nav_candidate_decision result. Its
    # checksum/family census already comes from the verified immutable review.
    frontier = nav.get('review_family_journal_frontier')
    if not isinstance(frontier, list) or not frontier:
        raise ValueError('active8_nav_journal_frontier_missing')
    # No business-date filter: a later accounting day must invalidate a stale
    # export too. One bound JSON value avoids per-member placeholder limits.
    return ("""SELECT CASE WHEN NOT EXISTS (
        SELECT 1 FROM json_each(?) f WHERE
          (SELECT COUNT(*) FROM paired_nav_daily_journal_v1 j
            WHERE j.pair_id=json_extract(f.value,'$.pair_id'))
            != json_extract(f.value,'$.accounted_sessions')
          OR (SELECT session_date FROM paired_nav_daily_journal_v1 j
            WHERE j.pair_id=json_extract(f.value,'$.pair_id') ORDER BY session_date DESC LIMIT 1)
            IS NOT json_extract(f.value,'$.last_session_date')
          OR (SELECT payload_checksum FROM paired_nav_daily_journal_v1 j
            WHERE j.pair_id=json_extract(f.value,'$.pair_id') ORDER BY session_date DESC LIMIT 1)
            IS NOT json_extract(f.value,'$.last_journal_checksum')
        ) THEN 1 ELSE json('active8_nav_journal_frontier_changed') END AS nav_journal_stable""",
        [encode(frontier)])


# ── Card #954 (P1 learning Batch 6): PG-native SQL & guard locks (additive; D1 unchanged) ──
#
# Shared CAS guard aligned byte-for-byte with:
#   - worker/src/lib/pairedNavJournalFrontier.ts (954-b3 / PR #937)
#   - ml-controller/services/paired_nav_journal.py (954-ng / PR #935)
#   - ml-controller/services/learning_write_outbox.py (954-b4)
# Callers execute inside the promotion transaction BEFORE `JOURNAL_FRONTIER_GUARD_PG_SQL`:
#   1. PAIRED_NAV_JOURNAL_FRONTIER_LOCK_TIMEOUT_PG_SQL (`SET LOCAL lock_timeout = '5s'`)
#   2. PAIRED_NAV_JOURNAL_FRONTIER_ADVISORY_LOCK_PG_SQL (per pair_id in ascending order)
#   3. PAIRED_NAV_JOURNAL_FRONTIER_LOCK_FOR_SHARE_PG_SQL (`FOR SHARE` on journal rows)
#   4. JOURNAL_FRONTIER_GUARD_PG_SQL

PAIRED_NAV_JOURNAL_FRONTIER_LOCK_TIMEOUT_PG_SQL = "SET LOCAL lock_timeout = '5s'"

PAIRED_NAV_JOURNAL_FRONTIER_ADVISORY_LOCK_PG_SQL = (
    "SELECT pg_advisory_xact_lock(hashtextextended('learning:paired_nav_daily_journal:' || $1::text, 0))"
)

PAIRED_NAV_JOURNAL_FRONTIER_LOCK_FOR_SHARE_PG_SQL = """
SELECT pair_id, session_date
  FROM learning.paired_nav_daily_journal_v1
 WHERE pair_id = $1
 ORDER BY pair_id ASC, session_date ASC
 FOR SHARE
""".strip()

JOURNAL_FRONTIER_GUARD_PG_SQL = """
SELECT CASE WHEN NOT EXISTS (
  SELECT 1
    FROM jsonb_array_elements($1::text::jsonb) AS f(value)
   WHERE (SELECT COUNT(*)
            FROM learning.paired_nav_daily_journal_v1 j
           WHERE j.pair_id = (f.value ->> 'pair_id'))
         <> (f.value ->> 'accounted_sessions')::BIGINT
      OR (SELECT j.session_date
            FROM learning.paired_nav_daily_journal_v1 j
           WHERE j.pair_id = (f.value ->> 'pair_id')
           ORDER BY j.session_date DESC
           LIMIT 1) IS DISTINCT FROM (f.value ->> 'last_session_date')
      OR (SELECT j.payload_checksum
            FROM learning.paired_nav_daily_journal_v1 j
           WHERE j.pair_id = (f.value ->> 'pair_id')
           ORDER BY j.session_date DESC
           LIMIT 1) IS DISTINCT FROM (f.value ->> 'last_journal_checksum')
) THEN 1
  ELSE CAST(('active8_nav_journal_frontier_changed' || substr(clock_timestamp()::TEXT, 1, 0)) AS INTEGER)
END AS nav_journal_stable
""".strip()
