"""M12 evidence collector: build an r4-gate-evidence-v1 bundle from read-only sources.

Reads each domain (`paper`, `ops`, `execution`) through `db:routing:v1:<domain>`
(either SELECT-only D1 shadow clients or READ ONLY Cloud SQL PG16 queries) and KV
through strict GETs; writes only the local evidence file. If routing config is
unreadable/missing or PG is unreachable, records the affected day(s) as
`not_received` (「沒有收到」) — never pass and never falling back to stale D1.
Supports preserving already-collected pre-cutover records (`--prior-evidence`).

Usage:
    python tools/live/r4_gate_collect.py [--calendar-start 2026-12-08] \
        --manual manual.json [--signal signal.json] [--prior-evidence prior.json] --out evidence.json
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import importlib.util
import json
import math
import subprocess
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("r4_gate_check", Path(__file__).with_name("r4_gate_check.py"))
gate = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gate)
if "live_db_reader" in sys.modules:
    live_db = sys.modules["live_db_reader"]
else:
    _db_spec = importlib.util.spec_from_file_location("live_db_reader", Path(__file__).with_name("live_db_reader.py"))
    live_db = importlib.util.module_from_spec(_db_spec)
    sys.modules[_db_spec.name] = live_db
    _db_spec.loader.exec_module(live_db)
TW = gate.TW

COLLECTOR_DOMAINS: tuple[str, ...] = ("paper", "ops", "execution")
NOT_RECEIVED_STATUS = "not_received"
NOT_RECEIVED_LABEL = "沒有收到"

Query = Callable[[str, str, list[Any]], list[Mapping[str, Any]]]  # (domain, sql, params) -> rows
KvGet = Callable[[str], Any]  # key -> raw text or None (strict: raises on transport errors)
ReadManifest = Callable[[str], Mapping[str, Any]]
ReadMergedAt = Callable[[str], str]
VerifyMainCommit = Callable[[str, str, str], None]

PAPER_ACCOUNT_ID = 1
MANIFEST_REL_PATH = "ml-controller/services/native_execution_behavior_release.json"
MANIFEST_IDENTITY_FIELDS = ("runtime_admission", "execution_owner_version", "authorization")
MANIFEST_RELEASE_PAIR_FIELDS = ("runtime_admission", "execution_owner_version")
# Manual fields copied verbatim; r4_gate_check validates each one.
MANUAL_FIELDS = ("slice_a_identity", "allocator_decisions", "live_tests", "slippage_band")
# G2 counters with no stored source or agreed definition yet (left out: G2 fails on them).
UNDEFINED_HEALTH = ("ledger_cross_write",)
SCOPE_ERROR_MARKERS = ("paper_execution_scope", "paper_execution_unscoped_database", "clock_regression")
TICKET_ERROR_STATUSES = ("error", "blocked")
LIVE_ACCOUNT_SCOPE_PREFIX = "live:sinopac:"
LIVE_ACCOUNT_SCOPE_UPPER = "live:sinopac;"
TICKET_SCOPE_VIOLATIONS_SQL_PREFIX = (
    "SELECT COUNT(*) AS n FROM scheduler_execution_tickets_v1 "
    "WHERE status IN ('error','blocked') AND business_date=? AND ("
)
ACCOUNT_OBSERVATION_FIRST_SCOPE_SQL = (
    "SELECT MIN(account_scope) AS account_scope FROM live_account_observations_v1 "
    "WHERE account_scope>=? AND account_scope<?"
)
ACCOUNT_OBSERVATION_NEXT_SCOPE_SQL = (
    "SELECT MIN(account_scope) AS account_scope FROM live_account_observations_v1 "
    "WHERE account_scope>? AND account_scope<?"
)
ACCOUNT_OBSERVATION_MAX_SCOPES = 64
ACCOUNT_OBSERVATION_LATEST_SQL = (
    "SELECT account_scope,request_id,observed_at FROM live_account_observations_v1 "
    "WHERE account_scope=? ORDER BY observed_at DESC, request_id DESC LIMIT 1"
)
ACCOUNT_OBSERVATION_GET_SQL = (
    "SELECT payload_json,sha256 FROM live_account_observations_v1 "
    "WHERE account_scope=? AND request_id=?"
)
# Card #949 (832-G2b): earliest created_at per symbol across ALL runs (including superseded)
# on trade_date, using only idx_pending_buy_runs_trade_date and idx_pending_buy_items_run (0 SCAN).
PENDING_BUYS_AFTER_0845_SQL = (
    "SELECT i.symbol, MIN(i.created_at) AS first_created_at "
    "FROM pending_buy_runs r "
    "JOIN pending_buy_items i ON i.run_id=r.id "
    "WHERE r.trade_date=? "
    "GROUP BY i.symbol "
    "HAVING MIN(i.created_at)>?"
)
EVENING_CHAIN_ROOT_SQL = (
    "SELECT status FROM scheduler_execution_tickets_v1 "
    "WHERE scheduler_job_id='evening-chain' "
    "AND business_date=? AND ticket_kind='physical_root' "
    "ORDER BY updated_at DESC, ticket_id DESC LIMIT 1"
)
# Card #949 (832-G2b + CR r1 F1): same-evening stage inspection on as_of.
# Only in-progress root statuses inspect stages; error/blocked/skipped/missing/unknown root -> 1 (basis='root').
# daily-snapshot lives in intraday_guard; the other 9 required stages + pipeline/recommendation live in daily_readiness.
EVENING_CHAIN_ROOT_IN_PROGRESS_STATUSES: tuple[str, ...] = (
    "accepted",
    "queued",
    "running",
    "triggered",
)
SAME_EVENING_CHAIN_IDS: tuple[str, ...] = ("daily_readiness", "intraday_guard")
SAME_EVENING_REQUIRED_STAGES: tuple[str, ...] = (
    "market-close-refresh",
    "daily-snapshot",
    "finlab-v4-backfill",
    "update",
    "indicator-queue",
    "regime-compute",
    "strategy-learning-mature-evidence",
    "screener",
    "allocator-ev-readiness",
    "ml-predict",
)
# Next-morning stages (~07:30 NTD): pending/running/success/missing on as_of evening is OK,
# but terminal failure on as_of evening must fail closed (1).
SAME_EVENING_FAILURE_WATCH_STAGES: tuple[str, ...] = (
    "pipeline",
    "recommendation",
)
SAME_EVENING_TERMINAL_FAILURE_STATUSES: tuple[str, ...] = (
    "error",
    "blocked",
    "skipped",
)
SAME_EVENING_QUERY_STAGES: tuple[str, ...] = (
    *SAME_EVENING_REQUIRED_STAGES,
    *SAME_EVENING_FAILURE_WATCH_STAGES,
)
SAME_EVENING_STAGES_SQL = (
    "SELECT stage_id, status FROM ops_chain_stage_state_v1 "
    "WHERE business_date=? "
    f"AND chain_id IN ({','.join('?' for _ in SAME_EVENING_CHAIN_IDS)}) "
    f"AND stage_id IN ({','.join('?' for _ in SAME_EVENING_QUERY_STAGES)})"
)


def _default_read_manifest(commit: str, *, repo: Path | None = None) -> Mapping[str, Any]:
    repo_path = ROOT if repo is None else repo
    raw = subprocess.check_output(
        ["git", "-C", str(repo_path), "show", f"{commit}:{MANIFEST_REL_PATH}"],
        text=True,
    )
    parsed = json.loads(raw)
    if not isinstance(parsed, Mapping):
        raise RuntimeError(f"manifest_invalid:{commit}")
    return parsed


def _manifest_triplet(manifest: Mapping[str, Any]) -> tuple[Any, Any, Any]:
    return tuple(manifest.get(field) for field in MANIFEST_IDENTITY_FIELDS)


def _manifest_release_pair(manifest: Mapping[str, Any]) -> tuple[Any, Any]:
    return (manifest.get(MANIFEST_RELEASE_PAIR_FIELDS[0]), manifest.get(MANIFEST_RELEASE_PAIR_FIELDS[1]))


def _ensure_not_shallow_repo(repo: Path) -> None:
    proc = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "--is-shallow-repository"],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0 or proc.stdout.strip() != "false":
        raise RuntimeError(f"shallow_repository_not_allowed:{proc.stdout.strip() or proc.returncode}")


def _first_parent_sha(commit_sha: str, *, repo: Path | None = None) -> str | None:
    repo_path = ROOT if repo is None else repo
    proc = subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "--verify", f"{commit_sha}^1"],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0 or not proc.stdout.strip():
        return None
    return proc.stdout.strip()


def _read_manifest_optional(commit_sha: str, *, repo: Path | None = None) -> Mapping[str, Any] | None:
    """Read MANIFEST_REL_PATH at commit_sha, or return None only when absent from its tree.

    Uses ``git ls-tree`` so any git or missing-object error (including missing blobs in an
    offline ``--filter=blob:none`` partial clone) raises instead of treating the file as absent.
    """
    repo_path = ROOT if repo is None else repo
    proc = subprocess.run(
        ["git", "-C", str(repo_path), "ls-tree", commit_sha, "--", MANIFEST_REL_PATH],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"manifest_tree_lookup_failed:{commit_sha}:{proc.stderr.strip() or proc.returncode}")
    if not proc.stdout.strip():
        return None
    return _default_read_manifest(commit_sha, repo=repo_path)


def _default_verify_main_commit(
    commit: str,
    expected_grant_key: str,
    expected_execution_owner_version: str,
    *,
    repo: Path | None = None,
    main_ref: str | None = None,
) -> None:
    """Verify commit is in main's history (non-shallow) and its manifest matches receipt identity."""
    repo_path = ROOT if repo is None else repo
    _ensure_not_shallow_repo(repo_path)
    if not gate._is_git_sha(commit):
        raise ValueError(f"bad_main_sha:{commit}")
    if not _non_empty_str(expected_grant_key) or not _non_empty_str(expected_execution_owner_version):
        raise ValueError(f"bad_main_sha_expected_identity:{commit}")
    main_sha = _resolve_main_sha(repo_path, main_ref=main_ref)
    resolved = subprocess.run(
        ["git", "-C", str(repo_path), "rev-parse", "--verify", f"{commit}^{{commit}}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if resolved.returncode != 0 or resolved.stdout.strip() != commit:
        raise RuntimeError(f"main_sha_not_found:{commit}")
    is_anc = subprocess.run(
        ["git", "-C", str(repo_path), "merge-base", "--is-ancestor", commit, main_sha],
        capture_output=True,
        text=True,
        check=False,
    )
    if is_anc.returncode != 0:
        raise RuntimeError(f"main_sha_not_in_main:{commit}")
    manifest = _default_read_manifest(commit, repo=repo_path)
    if (
        manifest.get("runtime_admission") != expected_grant_key
        or manifest.get("execution_owner_version") != expected_execution_owner_version
    ):
        raise RuntimeError(f"main_sha_manifest_mismatch:{commit}")


def _resolve_main_sha(repo: Path, main_ref: str | None = None) -> str:
    refs = (main_ref,) if main_ref is not None else ("refs/remotes/origin/main", "refs/heads/main")
    for ref in refs:
        proc = subprocess.run(
            ["git", "-C", str(repo), "rev-parse", "--verify", f"{ref}^{{commit}}"],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            return proc.stdout.strip()
    raise RuntimeError("main_ref_not_found")


def _find_introducing_commit(commit: str, *, repo: Path | None = None, main_ref: str | None = None) -> str:
    """Return the first-parent commit on main that introduced commit."""
    repo_path = ROOT if repo is None else repo
    if not gate._is_git_sha(commit):
        raise ValueError(f"bad_manifest_commit:{commit}")
    main_sha = _resolve_main_sha(repo_path, main_ref=main_ref)
    commit_sha = subprocess.check_output(
        ["git", "-C", str(repo_path), "rev-parse", "--verify", f"{commit}^{{commit}}"],
        text=True,
    ).strip()
    is_anc = subprocess.run(
        ["git", "-C", str(repo_path), "merge-base", "--is-ancestor", commit_sha, main_sha],
        check=False,
    )
    if is_anc.returncode != 0:
        raise RuntimeError(f"commit_not_merged_into_main:{commit_sha}")
    if commit_sha == main_sha:
        return commit_sha
    fp = subprocess.check_output(
        ["git", "-C", str(repo_path), "rev-list", "--first-parent", f"{commit_sha}..{main_sha}"],
        text=True,
    ).splitlines()
    anc = set(
        subprocess.check_output(
            ["git", "-C", str(repo_path), "rev-list", "--ancestry-path", f"{commit_sha}..{main_sha}"],
            text=True,
        ).splitlines()
    )
    on_spine = [h for h in fp if h in anc]
    if not on_spine:
        raise RuntimeError(f"merge_commit_not_found:{commit_sha}")
    earliest = on_spine[-1]
    p1 = subprocess.check_output(
        ["git", "-C", str(repo_path), "rev-parse", "--verify", f"{earliest}^1"],
        text=True,
    ).strip()
    return commit_sha if p1 == commit_sha else earliest


def _default_read_merged_at(commit: str, *, repo: Path | None = None, main_ref: str | None = None) -> str:
    """Return the ISO-8601 committer timestamp when this manifest version first entered main.

    Rejects shallow repositories, commits whose introducing commit on main does not carry
    the same (runtime_admission, execution_owner_version, authorization) triplet, and any
    introducing commit preceded on main's first-parent history by a manifest commit with
    the same (runtime_admission, execution_owner_version) pair (SPEC §10).
    """
    repo_path = ROOT if repo is None else repo
    _ensure_not_shallow_repo(repo_path)
    introducing_sha = _find_introducing_commit(commit, repo=repo_path, main_ref=main_ref)
    cur_manifest = _default_read_manifest(commit, repo=repo_path)
    if not isinstance(cur_manifest, Mapping):
        raise RuntimeError(f"manifest_invalid:{commit}")
    cur_triplet = _manifest_triplet(cur_manifest)
    cur_pair = _manifest_release_pair(cur_manifest)
    if not all(_non_empty_str(v) for v in cur_pair):
        raise RuntimeError(f"manifest_identity_missing:{commit}")
    intro_manifest = _default_read_manifest(introducing_sha, repo=repo_path)
    if not isinstance(intro_manifest, Mapping) or _manifest_triplet(intro_manifest) != cur_triplet:
        raise RuntimeError(f"manifest_not_introduced_by_commit:{introducing_sha}")
    p1_sha = _first_parent_sha(introducing_sha, repo=repo_path)
    if p1_sha is not None:
        prior_commits = subprocess.check_output(
            ["git", "-C", str(repo_path), "log", "--first-parent", "-m", "--format=%H", p1_sha, "--", MANIFEST_REL_PATH],
            text=True,
        ).splitlines()
        for prior_sha in dict.fromkeys(h.strip() for h in prior_commits if h.strip()):
            prior_manifest = _read_manifest_optional(prior_sha, repo=repo_path)
            if prior_manifest is None:
                continue
            if not isinstance(prior_manifest, Mapping):
                raise RuntimeError(f"manifest_invalid:{prior_sha}")
            if _manifest_release_pair(prior_manifest) == cur_pair:
                raise RuntimeError(f"manifest_already_on_main_before_commit:{introducing_sha}:{prior_sha}")
    merged_at = subprocess.check_output(
        ["git", "-C", str(repo_path), "show", "-s", "--format=%cI", introducing_sha],
        text=True,
    ).strip()
    gate._tz_datetime(merged_at, "merged_at")
    return merged_at


def _day_minus(day: str, days: int) -> str:
    return (date.fromisoformat(day) - timedelta(days=days)).isoformat()


def _utc_window(day: str) -> tuple[str, str]:
    """[start, end) in D1 'YYYY-MM-DD HH:MM:SS' UTC text for the Taiwan calendar date day."""
    start = datetime.fromisoformat(day).replace(tzinfo=TW).astimezone(timezone.utc)
    fmt = "%Y-%m-%d %H:%M:%S"
    return start.strftime(fmt), (start + timedelta(days=1)).strftime(fmt)


def _positive(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        return None
    return float(value)


def _iso_day(value: Any) -> str | None:
    try:
        return gate._day(value, "effective_from")
    except gate.EvidenceError:
        return None


def _non_empty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _canonical_observation(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _verify_account_observation_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    scope: str,
    request_id: str,
) -> dict[str, Any] | None:
    if not rows:
        return None
    payload = json.loads(rows[0]["payload_json"])
    digest = payload.pop("sha256")
    if (
        digest != rows[0]["sha256"]
        or digest != hashlib.sha256(_canonical_observation(payload).encode()).hexdigest()
        or payload.get("account_scope") != scope
        or payload.get("request_id") != request_id
    ):
        raise RuntimeError("live_account_observation_integrity_failed")
    return {**payload, "sha256": digest}


class Collector:
    def __init__(
        self,
        *,
        policy: Mapping[str, Any],
        manual: Mapping[str, Any],
        query: Query,
        kv_get: KvGet,
        now: datetime,
        signal: Mapping[str, Any] | None = None,
        read_manifest: ReadManifest | None = None,
        read_merged_at: ReadMergedAt | None = None,
        verify_main_commit: VerifyMainCommit | None = None,
        prior_evidence: Mapping[str, Any] | None = None,
        preserve_through: str | None = None,
        domain_sources: Mapping[str, str] | None = None,
    ) -> None:
        self.policy, self.manual, self.signal = policy, manual, signal
        self._query, self._kv, self.now = query, kv_get, now
        self._read_manifest: ReadManifest = read_manifest if read_manifest is not None else _default_read_manifest
        self._read_merged_at: ReadMergedAt = read_merged_at if read_merged_at is not None else _default_read_merged_at
        self._verify_main_commit: VerifyMainCommit = (
            verify_main_commit if verify_main_commit is not None else _default_verify_main_commit
        )
        self._prior_evidence = prior_evidence
        self._preserve_through = preserve_through
        self._refused_domains: dict[str, str] = {}
        if domain_sources is not None:
            self._domain_sources = {d: str(domain_sources[d]) for d in COLLECTOR_DOMAINS if d in domain_sources}
            for d in COLLECTOR_DOMAINS:
                self._domain_sources.setdefault(d, live_db.SOURCE_D1)
        elif hasattr(query, "domain_sources") and isinstance(getattr(query, "domain_sources"), Mapping):
            raw_sources = getattr(query, "domain_sources")
            self._domain_sources = {d: str(raw_sources.get(d, live_db.SOURCE_NOT_RECEIVED)) for d in COLLECTOR_DOMAINS}
        else:
            # A caller-supplied D1 query function does not route. Refuse any domain whose routing key says
            # it left D1 (or cannot be read); no key at all means the cutover has not started.
            self._domain_sources = {d: live_db.SOURCE_D1 for d in COLLECTOR_DOMAINS}
            for d in COLLECTOR_DOMAINS:
                reason = live_db.unrouted_d1_refusal(d, kv_get)
                if reason is not None:
                    self._refused_domains[d] = reason
                    self._domain_sources[d] = live_db.SOURCE_NOT_RECEIVED
        self._routing_decisions: dict[str, dict[str, Any]] = (
            query.routing_decisions_dict()
            if hasattr(query, "routing_decisions_dict") and callable(getattr(query, "routing_decisions_dict"))
            else {
                d: {"domain": d, "data_source": self._domain_sources[d]}
                for d in COLLECTOR_DOMAINS
            }
        )
        self.gaps: list[str] = []
        self._timeline_checked = False
        self._verified_timeline: list[dict[str, Any]] | None = None
        self._timeline_error: str | None = None
        self._evening_chain_basis: dict[str, Any] | None = None
        self._not_received_by_day: dict[str, dict[str, Any]] = {}
        self._day_data_sources: dict[str, dict[str, Any]] = {}
        self._runtime_domain_failures: dict[str, str] = {}

    def q(self, domain: str, sql: str, params: list[Any]) -> list[Mapping[str, Any]]:
        refused = self._refused_domains.get(domain)
        if refused is not None:
            raise live_db.DomainReadUnavailableError(domain=domain, reason=refused, source=live_db.SOURCE_NOT_RECEIVED)
        return self._query(domain, sql, params)

    def _effective_domain_sources(self) -> dict[str, str]:
        out = dict(self._domain_sources)
        for dom in self._runtime_domain_failures:
            out[dom] = live_db.SOURCE_NOT_RECEIVED
        return out

    def _mark_not_received(self, day: str, *, domain: str, reason: str) -> None:
        self._runtime_domain_failures[domain] = reason
        entry = self._not_received_by_day.get(day)
        if entry is None:
            entry = {
                "date": day,
                "status": NOT_RECEIVED_STATUS,
                "label": NOT_RECEIVED_LABEL,
                "failed_domains": [],
                "reasons": [],
            }
            self._not_received_by_day[day] = entry
        if domain not in entry["failed_domains"]:
            entry["failed_domains"].append(domain)
        tagged = reason if reason.endswith(f":{domain}") else f"{reason}:{domain}"
        if tagged not in entry["reasons"]:
            entry["reasons"].append(tagged)
        gap = f"{NOT_RECEIVED_STATUS}:{day}:{tagged}"
        if gap not in self.gaps:
            self.gaps.append(gap)
        self._day_data_sources[day] = {
            "data_source": NOT_RECEIVED_STATUS,
            "domain_sources": {
                "paper": self._effective_domain_sources()["paper"],
                "ops": self._effective_domain_sources()["ops"],
            },
            "preserved": False,
            "status": NOT_RECEIVED_STATUS,
        }

    def _resolve_preserved(
        self, start_day: str
    ) -> tuple[str | None, dict[str, dict[str, Any]], dict[str, dict[str, Any]], str | None, str]:
        """Extract already-collected pre-cutover records from prior_evidence without recalculating."""
        if self._prior_evidence is None:
            return None, {}, {}, None, live_db.SOURCE_D1
        prior = self._prior_evidence
        if not isinstance(prior, Mapping) or prior.get("schema_version") != "r4-gate-evidence-v1":
            raise ValueError("prior_evidence_schema_invalid")
        if prior.get("calendar_start") != start_day:
            raise ValueError(f"prior_evidence_calendar_start_mismatch:{prior.get('calendar_start')}!={start_day}")
        prior_as_of = gate._day(prior.get("as_of"), "prior_evidence.as_of")
        cutoff = (
            gate._day(self._preserve_through, "preserve_through")
            if self._preserve_through is not None
            else prior_as_of
        )
        prior_source = str(prior.get("data_source") or live_db.SOURCE_D1)
        # The prior as_of row is final only when its evening-chain root had already succeeded. Otherwise it is
        # that evening's provisional view (root still running) and must be collected again.
        prior_collector = prior.get("collector")
        basis = prior_collector.get("evening_chain_basis") if isinstance(prior_collector, Mapping) else None
        as_of_final = (isinstance(basis, Mapping) and basis.get("day") == prior_as_of
                       and basis.get("basis") == "root" and basis.get("root_status") == "success")

        def keep(row: Any) -> bool:
            if not isinstance(row, Mapping) or not isinstance(row.get("date"), str) or row["date"] > cutoff:
                return False
            return row["date"] < prior_as_of or (row["date"] == prior_as_of and as_of_final)

        preserved_paper: dict[str, dict[str, Any]] = {}
        for row in prior.get("paper_days") or []:
            if keep(row):
                preserved_paper[row["date"]] = copy.deepcopy(dict(row))
        preserved_net: dict[str, dict[str, Any]] = {}
        for row in prior.get("net_excess_days") or []:
            if keep(row):
                preserved_net[row["date"]] = copy.deepcopy(dict(row))
        return cutoff, preserved_paper, preserved_net, gate.sha256_of(prior), prior_source

    # --- calendar ---------------------------------------------------------

    def calendar(self, start: str) -> tuple[str, list[dict[str, Any]], list[str], set[str]]:
        """as_of, the ad hoc closures to emit, the trading days [start-lookback, as_of], all closures."""
        today = self.now.astimezone(TW).date().isoformat()
        official = set(self.policy["calendar"]["official_closures"])
        confirmed = {row["date"]: row for row in self.manual.get("ad_hoc_closures_confirmed") or []
                     if isinstance(row, Mapping) and isinstance(row.get("date"), str)}
        kv_closed: dict[str, str] = {}
        day = date.fromisoformat(_day_minus(start, 14))
        while day.isoformat() <= today:
            if day.weekday() < 5:
                raw = self._kv(f"holiday:{day.isoformat()}")
                if raw:
                    kv_closed[day.isoformat()] = str(raw)
            day += timedelta(days=1)
        ad_hoc: list[dict[str, Any]] = []
        closed_all = set(official)
        for closed in sorted((set(kv_closed) - official) | set(confirmed)):
            closed_all.add(closed)
            if closed < start:
                continue  # only the lookback for the first day's previous session; not in the gate window
            row = confirmed.get(closed)
            if row is not None and row.get("wei_confirmed") is True:
                ad_hoc.append({"date": closed, "wei_confirmed": True, "reason": row.get("reason")})
                if closed not in kv_closed:
                    self.gaps.append(f"ad_hoc_closure_not_in_holiday_kv:{closed}")
            else:
                # Listed so the calendar matches holiday KV; G1 fails until Wei confirms it.
                ad_hoc.append({"date": closed, "wei_confirmed": False, "reason": kv_closed.get(closed, "")[:200]})
                self.gaps.append(f"ad_hoc_closure_unconfirmed:{closed}")
        days = gate.trading_days(_day_minus(start, 14), today, closed_all)
        if not days:
            raise RuntimeError("no_trading_day_before_today")
        return days[-1], ad_hoc, days, closed_all

    # --- paper days ---------------------------------------------------------

    def _validate_timeline(self) -> tuple[list[dict[str, Any]] | None, str | None]:
        """Verify every release_timeline row against its git manifest_commit (fail-closed)."""
        if self._timeline_checked:
            return self._verified_timeline, self._timeline_error
        self._timeline_checked = True
        timeline = self.manual.get("release_timeline")
        if not isinstance(timeline, list) or any(
            not isinstance(r, Mapping) or _iso_day(r.get("effective_from")) is None for r in timeline
        ):
            self._timeline_error = "release_timeline_malformed"
            return None, self._timeline_error
        if any(
            not _non_empty_str(r.get("grant_key")) or not _non_empty_str(r.get("execution_owner_version"))
            for r in timeline
        ):
            self._timeline_error = "release_incomplete"
            return None, self._timeline_error
        dates = [r["effective_from"] for r in timeline]
        if len(set(dates)) != len(dates):
            self._timeline_error = "release_ambiguous"
            return None, self._timeline_error
        verified: list[dict[str, Any]] = []
        unverified_any = False
        for row in timeline:
            eff = row["effective_from"]
            commit = row.get("manifest_commit")
            auth = row.get("authorization")
            if "merged_at" in row or not gate._is_git_sha(commit) or not _non_empty_str(auth):
                self.gaps.append(f"release_timeline_unverified:{eff}")
                unverified_any = True
                continue
            try:
                manifest = self._read_manifest(commit)
                merged_at = self._read_merged_at(commit)
                gate._tz_datetime(merged_at, "merged_at")
            except Exception:  # noqa: BLE001
                self.gaps.append(f"release_timeline_unverified:{eff}")
                unverified_any = True
                continue
            if (
                not isinstance(manifest, Mapping)
                or manifest.get("runtime_admission") != row["grant_key"]
                or manifest.get("execution_owner_version") != row["execution_owner_version"]
                or manifest.get("authorization") != auth
            ):
                self.gaps.append(f"release_timeline_unverified:{eff}")
                unverified_any = True
                continue
            verified_row = dict(row)
            verified_row["merged_at"] = merged_at
            verified.append(verified_row)
        if unverified_any:
            self._timeline_error = "release_timeline_malformed"
            return None, self._timeline_error
        self._verified_timeline = verified
        return verified, None

    def _release(self, day: str) -> Mapping[str, Any] | str:
        """The release live on day, or why there is none. One malformed or unverified row voids
        the timeline: skipping it could hide a later identity change behind an earlier release."""
        verified, err = self._validate_timeline()
        if err is not None:
            return err
        rows = [r for r in (verified or []) if r["effective_from"] <= day]
        if not rows:
            return "no_release"
        latest = max(r["effective_from"] for r in rows)
        current = [r for r in rows if r["effective_from"] == latest]
        if len(current) != 1:
            return "release_ambiguous"
        return current[0]

    def identity(self, day: str, signal_date: str) -> dict[str, str] | None:
        """grant_key/execution_owner_version from the verified release timeline;
        l3/allocator identity from the activated L4 plan of the previous trading day."""
        plans = self.q("paper", "SELECT plan_id,policy_identity,payload_json FROM l4_portfolio_plans_v1 "
                                "WHERE account_id=? AND activated=1 AND signal_date=? ORDER BY created_at",
                       [PAPER_ACCOUNT_ID, signal_date])
        identities = set()
        for plan in plans:
            l3 = json.loads(plan["payload_json"]).get("l3_identity")
            if not isinstance(l3, Mapping) or not l3:
                identities.add(None)
            else:
                identities.add((gate.sha256_of(dict(l3)), str(plan["policy_identity"])))
        release = self._release(day)
        if len(identities) != 1 or None in identities or isinstance(release, str):
            self.gaps.append(f"paper_day_identity_unavailable:{day}:"
                             + (release if isinstance(release, str) else f"plans={len(plans)}"))
            return None
        (l3_sha, policy_identity), = identities
        return {"grant_key": release["grant_key"], "execution_owner_version": release["execution_owner_version"],
                "l3_identity": l3_sha, "allocator_identity": policy_identity}

    def pending_buys_after_0845(self, day: str) -> int:
        """Count symbols whose earliest created_at across ALL runs (including superseded) on day is > 08:45 TW."""
        cutoff = datetime.fromisoformat(f"{day}T08:45:00").replace(tzinfo=TW).astimezone(timezone.utc)
        rows = self.q("paper", PENDING_BUYS_AFTER_0845_SQL, [day, cutoff.strftime("%Y-%m-%d %H:%M:%S")])
        return len(rows)

    def nav_quote_date_mismatch(self, day: str) -> int:
        """Marks not dated the valuation session, unfinished valuations, or no verified valuation."""
        rows = self.q("paper", "SELECT status,reason,detail_json FROM paper_execution_events "
                               "WHERE account_id=? AND trade_date=? AND event_type='snapshot_audit' ORDER BY id",
                      [PAPER_ACCOUNT_ID, day])
        count = sum(1 for r in rows if r["status"] == "pending_valuation")
        verified = [r for r in rows if r["status"] == "verified" and r["reason"] == "dated_marks_complete"]
        if not verified:
            return count + 1
        detail = json.loads(verified[-1]["detail_json"] or "{}")  # the latest re-valuation
        evidence = detail.get("mark_evidence") or {}
        held = detail.get("positions") or {}
        if not isinstance(held, Mapping) or not isinstance(evidence, Mapping):
            return count + 1  # unreadable valuation receipt
        count += sum(1 for symbol, shares in held.items() if shares and symbol not in evidence)
        for mark in evidence.values():
            if not isinstance(mark, Mapping) or mark.get("price_date") != day:
                count += 1
                continue
            stamp = mark.get("quote_time") if mark.get("quote_time") is not None else mark.get("observed_at")
            if stamp is not None:
                try:
                    at = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
                    # Naive broker times are Taiwan local time (Worker quoteBelongsToSession).
                    at = at if at.tzinfo else at.replace(tzinfo=TW)
                    count += at.astimezone(TW).date().isoformat() != day
                except ValueError:
                    count += 1
        return count

    def scope_violations(self, day: str) -> int:
        """Proxy: no store records scope violations; count stage/ticket errors that name one."""
        like = " OR ".join("last_error LIKE ?" for _ in SCOPE_ERROR_MARKERS)
        params = [day, *(f"%{m}%" for m in SCOPE_ERROR_MARKERS)]
        stages = self.q("ops", f"SELECT COUNT(*) AS n FROM pipeline_stage_runs WHERE business_date=? AND ({like})",
                        params)
        tickets = self.q("ops", f"{TICKET_SCOPE_VIOLATIONS_SQL_PREFIX}{like})", params)
        return int(stages[0]["n"]) + int(tickets[0]["n"])

    def _same_evening_stages_status(
        self, day: str
    ) -> tuple[int, dict[str, str], dict[str, str], list[str]]:
        """Check all 10 required stages + 2 failure-watch stages (pipeline, recommendation) in one PK query.

        Required stages must all be 'success' (missing/read failure/any non-'success' -> 1).
        Failure-watch stages fail closed (1) if already in ('error', 'blocked', 'skipped');
        'pending', 'running', 'success', or absent stays 0.
        """
        try:
            rows = self.q(
                "ops",
                SAME_EVENING_STAGES_SQL,
                [day, *SAME_EVENING_CHAIN_IDS, *SAME_EVENING_QUERY_STAGES],
            )
        except live_db.DomainReadUnavailableError:
            # Routing unreadable/missing or PG unreachable must mark the day `not_received`.
            raise
        except Exception:  # noqa: BLE001
            return (
                1,
                {stage: "unreadable" for stage in SAME_EVENING_REQUIRED_STAGES},
                {stage: "unreadable" for stage in SAME_EVENING_FAILURE_WATCH_STAGES},
                ["stages:unreadable"],
            )
        observed: dict[str, list[str]] = {}
        for row in rows:
            stage_id = row.get("stage_id")
            if isinstance(stage_id, str):
                status = row.get("status")
                observed.setdefault(stage_id, []).append(str(status) if status is not None else "missing")
        stages: dict[str, str] = {}
        next_morning_stages: dict[str, str] = {}
        blockers: list[str] = []
        incomplete = 0
        for stage in SAME_EVENING_REQUIRED_STAGES:
            statuses = observed.get(stage)
            if not statuses:
                stages[stage] = "missing"
                blockers.append(f"stage:{stage}:missing")
                incomplete = 1
            elif all(s == "success" for s in statuses):
                stages[stage] = "success"
            else:
                bad = next(s for s in statuses if s != "success")
                stages[stage] = bad
                blockers.append(f"stage:{stage}:{bad}")
                incomplete = 1
        for stage in SAME_EVENING_FAILURE_WATCH_STAGES:
            statuses = observed.get(stage)
            if not statuses:
                next_morning_stages[stage] = "missing"
                continue
            bad = next((s for s in statuses if s in SAME_EVENING_TERMINAL_FAILURE_STATUSES), None)
            if bad is not None:
                next_morning_stages[stage] = bad
                blockers.append(f"stage:{stage}:{bad}")
                incomplete = 1
            else:
                next_morning_stages[stage] = statuses[0]
        return incomplete, stages, next_morning_stages, blockers

    def evening_chain_incomplete(self, day: str, *, as_of: str | None = None) -> int:
        """Check evening-chain completion for day.

        Non-as_of days require the latest evening-chain physical_root ticket to be 'success'.
        On as_of:
          - root == 'success' -> 0 (basis='root', stages not consulted).
          - root in {'accepted', 'queued', 'running', 'triggered'} -> inspect ops_chain_stage_state_v1
            (all 10 required stages must be 'success'; pipeline/recommendation must not be error/blocked/skipped).
          - root in {'error', 'blocked', 'skipped'}, missing (None), or any unrecognized status -> 1
            (basis='root', stages not consulted).
        """
        rows = self.q("ops", EVENING_CHAIN_ROOT_SQL, [day])
        root_status = rows[0]["status"] if rows else None
        if day != as_of:
            return 0 if root_status == "success" else 1
        if root_status == "success":
            self._evening_chain_basis = {
                "day": day,
                "basis": "root",
                "root_status": "success",
                "incomplete": 0,
                "blockers": [],
                "stages": None,
                "next_morning_stages": None,
            }
            return 0
        if root_status not in EVENING_CHAIN_ROOT_IN_PROGRESS_STATUSES:
            blocker = "root:missing" if root_status is None else f"root:{root_status}"
            self._evening_chain_basis = {
                "day": day,
                "basis": "root",
                "root_status": root_status,
                "incomplete": 1,
                "blockers": [blocker],
                "stages": None,
                "next_morning_stages": None,
            }
            return 1
        incomplete, stages, next_morning_stages, blockers = self._same_evening_stages_status(day)
        self._evening_chain_basis = {
            "day": day,
            "basis": "same_evening_stages",
            "root_status": root_status,
            "incomplete": incomplete,
            "blockers": blockers,
            "stages": stages,
            "next_morning_stages": next_morning_stages,
        }
        return incomplete

    def paper_days(
        self,
        window: list[str],
        previous: Mapping[str, str],
        *,
        as_of: str | None = None,
        preserved: Mapping[str, dict[str, Any]] | None = None,
        prior_default_source: str = live_db.SOURCE_D1,
    ) -> list[dict[str, Any]]:
        out = []
        preserved_map = preserved or {}
        for day in window:
            if day in preserved_map:
                row_copy = copy.deepcopy(preserved_map[day])
                out.append(row_copy)
                row_src = str(row_copy.get("data_source") or prior_default_source)
                row_dom_src = row_copy.get("domain_sources")
                self._day_data_sources[day] = {
                    "data_source": row_src,
                    "domain_sources": (
                        dict(row_dom_src)
                        if isinstance(row_dom_src, Mapping)
                        else {"paper": row_src, "ops": row_src}
                    ),
                    "preserved": True,
                    "status": "received",
                }
                continue
            try:
                identity = self.identity(day, previous[day])
                if identity is None:
                    continue  # no Paper record for this day: G1's streak ends here
                health = {
                    "pending_buys_after_0845": self.pending_buys_after_0845(day),
                    "nav_quote_date_mismatch": self.nav_quote_date_mismatch(day),
                    "paper_execution_scope_violation": self.scope_violations(day),
                    "evening_chain_incomplete": self.evening_chain_incomplete(day, as_of=as_of),
                }
            except live_db.DomainReadUnavailableError as exc:
                self._mark_not_received(day, domain=exc.domain, reason=exc.reason)
                continue
            dom_sources = {
                "paper": self._domain_sources["paper"],
                "ops": self._domain_sources["ops"],
            }
            day_source = live_db.summarize_overall_data_source(dom_sources)
            out.append({
                "date": day,
                "identity": identity,
                "health": health,
                "data_source": day_source,
                "domain_sources": dom_sources,
            })
            self._day_data_sources[day] = {
                "data_source": day_source,
                "domain_sources": dom_sources,
                "preserved": False,
                "status": "received",
            }
        if out:
            self.gaps.extend(f"health_undefined:{field}" for field in UNDEFINED_HEALTH)
        return out

    # --- returns and turnover -------------------------------------------------

    def net_excess_days(
        self,
        window: list[str],
        previous: Mapping[str, str],
        *,
        preserved: Mapping[str, dict[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        benchmark = self.manual.get("net_excess_benchmark")
        if benchmark not in ("benchmark_value", "twii_value"):
            benchmark = None
            self.gaps.append("net_excess_benchmark_undecided")
        preserved_map = preserved or {}
        days_to_fetch = [d for d in window if d not in preserved_map]
        snaps: dict[str, Mapping[str, Any]] = {}
        if days_to_fetch:
            query_days = sorted(set(days_to_fetch) | {previous[d] for d in days_to_fetch})
            marks = ",".join("?" for _ in query_days)
            try:
                snaps = {r["date"]: r for r in self.q(
                    "paper", f"SELECT date,total_value,benchmark_value,twii_value FROM paper_daily_snapshots "
                             f"WHERE account_id=? AND date IN ({marks})", [PAPER_ACCOUNT_ID, *query_days])}
            except live_db.DomainReadUnavailableError as exc:
                for day in days_to_fetch:
                    self._mark_not_received(day, domain=exc.domain, reason=exc.reason)
                return [copy.deepcopy(preserved_map[d]) for d in window if d in preserved_map]
        out = []
        paper_source = self._domain_sources["paper"]
        for day in window:
            if day in preserved_map:
                out.append(copy.deepcopy(preserved_map[day]))
                continue
            today, before = snaps.get(day), snaps.get(previous[day])
            nav, prev_nav = (_positive(today and today["total_value"]), _positive(before and before["total_value"]))
            if nav is None or prev_nav is None:
                self.gaps.append(f"paper_nav_missing:{day}")
                continue
            start, end = _utc_window(day)
            try:
                orders = self.q("paper", "SELECT shares,price,commission,tax FROM paper_orders "
                                         "WHERE account_id=? AND created_at>=? AND created_at<?",
                                [PAPER_ACCOUNT_ID, start, end])
            except live_db.DomainReadUnavailableError as exc:
                self._mark_not_received(day, domain=exc.domain, reason=exc.reason)
                continue
            traded = sum(abs(float(o["shares"]) * float(o["price"])) for o in orders)
            costs = sum(float(o["commission"] or 0) + float(o["tax"] or 0) for o in orders)
            account_return = nav / prev_nav - 1
            row: dict[str, Any] = {
                "date": day,
                "one_way_turnover": traded / prev_nav,
                "paper_account_return": account_return,
                "data_source": paper_source,
            }
            if benchmark is not None:
                bench, prev_bench = _positive(today[benchmark]), _positive(before[benchmark])
                if bench is None or prev_bench is None:
                    self.gaps.append(f"benchmark_missing:{day}")
                else:
                    # Gross of the costs Paper paid that day; G4 charges the fee-table cost on turnover.
                    row["gross_excess"] = account_return + costs / prev_nav - (bench / prev_bench - 1)
            out.append(row)
        return out

    # --- KV and execution reads -------------------------------------------------

    def kv_json(self, key: str) -> Any:
        raw = self._kv(key)
        return None if raw is None else json.loads(str(raw).lstrip("\ufeff"))

    def fees(self) -> dict[str, Any] | None:
        config = self.kv_json("trading:config")
        fees = config.get("fees") if isinstance(config, Mapping) else None
        if not isinstance(fees, Mapping) or "commission" not in fees or "tax" not in fees:
            self.gaps.append("trading_config_fees_missing")  # never the Worker defaults
            return None
        return {"commission": fees["commission"], "tax": fees["tax"]}

    def account_observation(self, *, as_of: str | None = None) -> dict[str, Any] | None:
        explicit_scope = self.manual.get("account_scope")
        if explicit_scope is not None:
            if not isinstance(explicit_scope, str) or not explicit_scope.startswith(LIVE_ACCOUNT_SCOPE_PREFIX):
                self.gaps.append("live_account_scope_invalid")
                return None
            scopes = [explicit_scope]
        else:
            scopes = []
            try:
                row = self.q("execution", ACCOUNT_OBSERVATION_FIRST_SCOPE_SQL,
                             [LIVE_ACCOUNT_SCOPE_PREFIX, LIVE_ACCOUNT_SCOPE_UPPER])
                scope = str(row[0]["account_scope"]) if row and row[0].get("account_scope") else None
                while scope is not None and len(scopes) < ACCOUNT_OBSERVATION_MAX_SCOPES:
                    scopes.append(scope)
                    nxt = self.q("execution", ACCOUNT_OBSERVATION_NEXT_SCOPE_SQL, [scope, LIVE_ACCOUNT_SCOPE_UPPER])
                    scope = str(nxt[0]["account_scope"]) if nxt and nxt[0].get("account_scope") else None
            except live_db.DomainReadUnavailableError as exc:
                if as_of is not None:
                    self._mark_not_received(as_of, domain=exc.domain, reason=exc.reason)
                return None

        candidates: list[Mapping[str, Any]] = []
        try:
            for scope in scopes:
                rows = self.q("execution", ACCOUNT_OBSERVATION_LATEST_SQL, [scope])
                if rows:
                    candidates.append(rows[0])
            if not candidates:
                self.gaps.append("live_account_observation_missing")
                return None
            latest = max(candidates, key=lambda r: (str(r.get("observed_at") or ""), str(r.get("request_id") or "")))
            obs_rows = self.q(
                "execution",
                ACCOUNT_OBSERVATION_GET_SQL,
                [latest["account_scope"], latest["request_id"]],
            )
        except live_db.DomainReadUnavailableError as exc:
            if as_of is not None:
                self._mark_not_received(as_of, domain=exc.domain, reason=exc.reason)
            return None
        return _verify_account_observation_rows(
            obs_rows,
            scope=str(latest["account_scope"]),
            request_id=str(latest["request_id"]),
        )  # integrity re-checked

    # --- bundle -------------------------------------------------------------

    def _resolve_calendar_start(self, calendar_start: str | None) -> str:
        slice_a = self.manual.get("slice_a_identity")
        first_day: str | None = None
        if isinstance(slice_a, Mapping) and slice_a.get("first_paper_day") is not None:
            first_day = gate._day(slice_a["first_paper_day"], "slice_a_identity.first_paper_day")
        if calendar_start is None:
            if first_day is None:
                raise ValueError("calendar_start_missing_and_slice_a_first_paper_day_absent")
            return first_day
        resolved = gate._day(calendar_start, "calendar_start")
        if first_day is not None and resolved != first_day:
            raise ValueError(f"calendar_start_mismatch_slice_a:{resolved}!={first_day}")
        return resolved

    def _validate_receipts(self) -> Any:
        """Verify receipt.release.main_sha is in main history and its manifest matches receipt identity (fail-closed)."""
        receipts = self.manual.get("d12_replay_receipts", [])  # none is a valid answer
        if not isinstance(receipts, list):
            return receipts
        verified: list[Any] = []
        for idx, entry in enumerate(receipts):
            if not isinstance(entry, Mapping):
                verified.append(entry)
                continue
            if gate._is_legacy_d12_receipt(dict(entry)):
                self.gaps.append(f"d12_receipt_legacy_format:{idx}")
                verified.append(entry)
                continue
            receipt_obj = entry.get("receipt")
            release_obj = receipt_obj.get("release") if isinstance(receipt_obj, Mapping) else None
            to_identity = receipt_obj.get("to_identity") if isinstance(receipt_obj, Mapping) else None
            main_sha = release_obj.get("main_sha") if isinstance(release_obj, Mapping) else None
            grant_key = release_obj.get("grant_key") if isinstance(release_obj, Mapping) else None
            owner_version = to_identity.get("execution_owner_version") if isinstance(to_identity, Mapping) else None
            if (
                not isinstance(main_sha, str)
                or not gate._is_git_sha(main_sha)
                or not _non_empty_str(grant_key)
                or not _non_empty_str(owner_version)
            ):
                self.gaps.append(f"d12_receipt_main_sha_unverified:{idx}")
                continue
            try:
                self._verify_main_commit(main_sha, grant_key, owner_version)
            except Exception:  # noqa: BLE001
                self.gaps.append(f"d12_receipt_main_sha_unverified:{idx}")
                continue
            verified.append(entry)
        return verified

    def collect(self, calendar_start: str | None = None) -> dict[str, Any]:
        self._evening_chain_basis = None
        self._not_received_by_day = {}
        self._day_data_sources = {}
        self._runtime_domain_failures = {}
        start_day = self._resolve_calendar_start(calendar_start)
        cutoff, preserved_paper, preserved_net, prior_sha, prior_source = self._resolve_preserved(start_day)
        as_of, ad_hoc, days, _ = self.calendar(start_day)
        window = [d for d in days if start_day <= d <= as_of]
        previous = {d: days[days.index(d) - 1] for d in window if days.index(d) > 0}
        if len(previous) != len(window):
            raise RuntimeError("calendar_lookback_too_short")
        evidence: dict[str, Any] = {"schema_version": "r4-gate-evidence-v1", "as_of": as_of,
                                    "calendar_start": start_day, "ad_hoc_closures": ad_hoc}
        for field in MANUAL_FIELDS:
            if field in self.manual:
                evidence[field] = self.manual[field]
            else:
                self.gaps.append(f"manual_missing:{field}")
        evidence["d12_replay_receipts"] = self._validate_receipts()
        verified_timeline, _ = self._validate_timeline()
        evidence["release_timeline"] = verified_timeline if verified_timeline is not None else []
        paper_days = self.paper_days(
            window,
            previous,
            as_of=as_of,
            preserved=preserved_paper,
            prior_default_source=prior_source,
        )
        net_excess_days = self.net_excess_days(window, previous, preserved=preserved_net)
        if isinstance(self.signal, Mapping) and {"oos_days", "oof"} <= set(self.signal):
            evidence["signal"] = {"oos_days": self.signal["oos_days"], "oof": self.signal["oof"]}
        else:
            self.gaps.append("signal_artifact_missing")
        obs = self.account_observation(as_of=as_of)
        # Any unpreserved day whose paper/ops read failed MUST be excluded from
        # `net_excess_days` so partial returns are never retained for a failed day.
        # Already-collected `paper_days` rows are NOT removed when a later domain
        # (e.g. `execution`) fails, so G1's trading_days count stays readable while
        # `gates["collection"]` (and G7) still fail closed on `not_received_days`.
        paper_ops_failed_days = {
            day
            for day, info in self._not_received_by_day.items()
            if set(info.get("failed_domains") or ()) & {"paper", "ops"}
        }
        if paper_ops_failed_days:
            net_excess_days = [
                r for r in net_excess_days if r["date"] not in paper_ops_failed_days or r["date"] in preserved_net
            ]
        evidence["paper_days"] = paper_days
        evidence["net_excess_days"] = net_excess_days
        for key, value in (("trading_config_fees", self.fees()), ("live_config", self.kv_json("trading:live_config")),
                           ("account_observation", obs)):
            if value is not None:
                evidence[key] = value
            elif key == "live_config":
                self.gaps.append("live_config_missing")
        effective_sources = self._effective_domain_sources()
        overall_source = live_db.summarize_overall_data_source(effective_sources)
        not_received_days = [self._not_received_by_day[d] for d in sorted(self._not_received_by_day)]
        collection_status = NOT_RECEIVED_STATUS if not_received_days else "ok"
        evidence["data_source"] = overall_source
        evidence["domain_sources"] = effective_sources
        evidence["collection_status"] = collection_status
        evidence["not_received_days"] = not_received_days
        evidence["collector"] = {
            "generated_at": self.now.astimezone(timezone.utc).isoformat(),
            "manual_sha256": gate.sha256_of(self.manual),
            "signal_sha256": gate.sha256_of(self.signal) if self.signal is not None else None,
            "manual_fields": [f for f in MANUAL_FIELDS if f in self.manual]
            + ["release_timeline (grant/owner/authorization, verified against manifest_commit)"],
            "evening_chain_basis": self._evening_chain_basis,
            "data_source": overall_source,
            "domain_sources": effective_sources,
            "routing_decisions": self._routing_decisions,
            "collection_status": collection_status,
            "not_received_days": not_received_days,
            "day_data_sources": dict(sorted(self._day_data_sources.items())),
            "preserved_through": cutoff,
            "prior_evidence_sha256": prior_sha,
            "gaps": self.gaps,
        }
        return evidence


HISTORY_PARITY_SCHEMA = "r4-history-parity-v1"
HISTORY_PARITY_DOMAINS: tuple[str, ...] = ("paper", "ops")
# The range SA 裁示 #1 requires. Defaults come from here, not from the receipt: a receipt that stops
# early must fail as out of range instead of shrinking the comparison to the days it happens to hold.
HISTORY_PARITY_START = "2026-12-24"
HISTORY_PARITY_END = "2027-01-08"
COLLECTED_HEALTH_FIELDS: tuple[str, ...] = (
    "pending_buys_after_0845",
    "nav_quote_date_mismatch",
    "paper_execution_scope_violation",
    "evening_chain_incomplete",
)
NET_EXCESS_COMPARE_FIELDS: tuple[str, ...] = (
    "one_way_turnover",
    "paper_account_return",
    "gross_excess",
)


def _parity_values_match(d1_val: Any, pg_val: Any) -> bool:
    if isinstance(d1_val, bool) or isinstance(pg_val, bool):
        return type(d1_val) is type(pg_val) and d1_val == pg_val
    if isinstance(d1_val, (int, float)) and isinstance(pg_val, (int, float)):
        a, b = float(d1_val), float(pg_val)
        return math.isfinite(a) and math.isfinite(b) and math.isclose(a, b, rel_tol=1e-12, abs_tol=1e-12)
    return d1_val == pg_val


def _index_receipt_rows_by_date(rows: Any, field_name: str) -> tuple[dict[str, Mapping[str, Any]], list[str]]:
    if not isinstance(rows, list):
        return {}, [f"d1_evidence_malformed:{field_name}"]
    indexed: dict[str, Mapping[str, Any]] = {}
    errors: list[str] = []
    for row in rows:
        if not isinstance(row, Mapping) or not isinstance(row.get("date"), str):
            errors.append(f"d1_evidence_malformed_row:{field_name}")
            continue
        day = row["date"]
        if day in indexed:
            errors.append(f"d1_evidence_duplicate_date:{field_name}:{day}")
            continue
        indexed[day] = row
    return indexed, errors


def verify_history_against_d1(
    *,
    policy: Mapping[str, Any],
    manual: Mapping[str, Any],
    d1_evidence: Mapping[str, Any],
    query: Query,
    kv_get: KvGet,
    now: datetime,
    history_start: str | None = None,
    history_end: str | None = None,
    read_manifest: ReadManifest | None = None,
    read_merged_at: ReadMergedAt | None = None,
    verify_main_commit: VerifyMainCommit | None = None,
) -> dict[str, Any]:
    """Post-cutover read-only historical parity verification (SA 裁示 #1).

    Re-collects every trading day in `[history_start, history_end]` (defaulting to
    `[HISTORY_PARITY_START, HISTORY_PARITY_END]`; a receipt that does not cover it is a FAIL)
    exclusively from Cloud SQL (PG) with ZERO D1 reads, then compares day-by-day and
    gate-by-gate (`G1_identity`, `G2_health`, `G4_net_excess`) against `d1_evidence`.

    Any missing imported row (e.g. missing `pending_buy_items` turning a FAIL day into PASS),
    any single gate discrepancy on any day, any `not_received` PG read, or any domain not
    routed to `cloudsql` returns `overall = "FAIL"` with exact `date`, `gate`, `d1_value`,
    and `pg_value`.
    """
    generated_at = now.astimezone(timezone.utc).isoformat()
    raw_sources: dict[str, str] = {}
    if hasattr(query, "domain_sources") and isinstance(getattr(query, "domain_sources"), Mapping):
        raw_sources = {str(k): str(v) for k, v in getattr(query, "domain_sources").items()}

    d1_before = int(getattr(query, "total_d1_queries", 0))
    pg_before = int(getattr(query, "total_pg_queries", 0))

    errors: list[str] = []
    mismatches: list[dict[str, Any]] = []
    per_day_status: dict[str, dict[str, Any]] = {}
    gaps: list[str] = []

    def _finish(
        *,
        h_start: str | None,
        h_end: str | None,
        days: list[str],
        d1_sha: str | None,
        d1_src: str | None,
        not_received: list[dict[str, Any]],
    ) -> dict[str, Any]:
        d1_exec = int(getattr(query, "total_d1_queries", d1_before)) - d1_before
        pg_exec = int(getattr(query, "total_pg_queries", pg_before)) - pg_before
        if d1_exec != 0:
            errors.append(f"unexpected_d1_queries_executed:{d1_exec}")
        overall = (
            "PASS"
            if (not errors and not mismatches and not not_received and bool(days) and d1_exec == 0)
            else "FAIL"
        )
        return {
            "schema_version": HISTORY_PARITY_SCHEMA,
            "generated_at": generated_at,
            "overall": overall,
            "history_start": h_start,
            "history_end": h_end,
            "days_checked": len(days),
            "days": list(days),
            "d1_receipt_sha256": d1_sha,
            "d1_data_source": d1_src,
            "pg_domain_sources": {d: raw_sources.get(d, live_db.SOURCE_NOT_RECEIVED) for d in HISTORY_PARITY_DOMAINS},
            "d1_queries_executed": d1_exec,
            "pg_queries_executed": pg_exec,
            "mismatch_count": len(mismatches),
            "mismatches": mismatches,
            "not_received_days": not_received,
            "per_day_status": per_day_status,
            "gaps": list(gaps),
            "errors": errors,
        }

    # 1. Validate D1 baseline receipt fail-closed.
    if not isinstance(d1_evidence, Mapping) or d1_evidence.get("schema_version") != "r4-gate-evidence-v1":
        errors.append("d1_evidence_schema_invalid")
        return _finish(h_start=history_start, h_end=history_end, days=[], d1_sha=None, d1_src=None, not_received=[])

    try:
        d1_sha = gate.sha256_of(dict(d1_evidence))
    except (TypeError, ValueError):
        errors.append("d1_evidence_not_canonical_json")
        return _finish(h_start=history_start, h_end=history_end, days=[], d1_sha=None, d1_src=None, not_received=[])

    raw_d1_src = d1_evidence.get("data_source")
    if raw_d1_src is None:
        d1_src = "d1_legacy"
    elif raw_d1_src == live_db.SOURCE_D1:
        d1_src = live_db.SOURCE_D1
    else:
        errors.append(f"d1_evidence_not_from_d1:{raw_d1_src}")
        return _finish(
            h_start=history_start,
            h_end=history_end,
            days=[],
            d1_sha=d1_sha,
            d1_src=str(raw_d1_src),
            not_received=[],
        )

    if d1_evidence.get("collection_status", "ok") != "ok" or d1_evidence.get("not_received_days", []) != []:
        errors.append("d1_evidence_incomplete")
        return _finish(h_start=history_start, h_end=history_end, days=[], d1_sha=d1_sha, d1_src=d1_src, not_received=[])

    try:
        d1_cal_start = gate._day(d1_evidence.get("calendar_start"), "d1_evidence.calendar_start")
        d1_as_of = gate._day(d1_evidence.get("as_of"), "d1_evidence.as_of")
        start_day = gate._day(history_start, "history_start") if history_start is not None else HISTORY_PARITY_START
        end_day = gate._day(history_end, "history_end") if history_end is not None else HISTORY_PARITY_END
    except gate.EvidenceError as exc:
        errors.append(f"invalid_history_date:{exc}")
        return _finish(
            h_start=history_start,
            h_end=history_end,
            days=[],
            d1_sha=d1_sha,
            d1_src=d1_src,
            not_received=[],
        )

    if start_day > end_day:
        errors.append(f"invalid_history_range:{start_day}>{end_day}")
        return _finish(h_start=start_day, h_end=end_day, days=[], d1_sha=d1_sha, d1_src=d1_src, not_received=[])
    if start_day < d1_cal_start or end_day > d1_as_of:
        errors.append(f"history_range_outside_d1_receipt:{start_day}..{end_day}!={d1_cal_start}..{d1_as_of}")
        return _finish(h_start=start_day, h_end=end_day, days=[], d1_sha=d1_sha, d1_src=d1_src, not_received=[])

    # 2. Strict PG-only pre-flight guard: refuse before running a single query if paper or ops is not Cloud SQL.
    for dom in HISTORY_PARITY_DOMAINS:
        src = raw_sources.get(dom)
        if src != live_db.SOURCE_CLOUDSQL:
            errors.append(f"domain_not_on_cloudsql:{dom}:{src or 'unknown'}")
    if errors:
        return _finish(h_start=start_day, h_end=end_day, days=[], d1_sha=d1_sha, d1_src=d1_src, not_received=[])

    def _pg_only_query(domain: str, sql: str, params: list[Any]) -> list[Mapping[str, Any]]:
        if domain not in HISTORY_PARITY_DOMAINS or raw_sources.get(domain) != live_db.SOURCE_CLOUDSQL:
            raise live_db.DomainReadUnavailableError(
                domain=domain,
                reason="history_parity_non_pg_domain_refused",
                source=live_db.SOURCE_NOT_RECEIVED,
            )
        return query(domain, sql, params)

    # 3. Build calendar window and re-collect exclusively from Cloud SQL (no prior preservation, finalized root status).
    collector = Collector(
        policy=policy,
        manual=manual,
        query=_pg_only_query,
        kv_get=kv_get,
        now=now,
        read_manifest=read_manifest,
        read_merged_at=read_merged_at,
        verify_main_commit=verify_main_commit,
        domain_sources={
            "paper": live_db.SOURCE_CLOUDSQL,
            "ops": live_db.SOURCE_CLOUDSQL,
            "execution": raw_sources.get("execution", live_db.SOURCE_NOT_RECEIVED),
        },
    )
    gaps = collector.gaps
    as_of, _, days, _ = collector.calendar(start_day)
    if end_day > as_of:
        errors.append(f"history_end_after_as_of:{end_day}>{as_of}")
        return _finish(h_start=start_day, h_end=end_day, days=[], d1_sha=d1_sha, d1_src=d1_src, not_received=[])
    window = [d for d in days if start_day <= d <= end_day]
    if not window:
        errors.append("empty_history_window")
        return _finish(h_start=start_day, h_end=end_day, days=[], d1_sha=d1_sha, d1_src=d1_src, not_received=[])
    previous = {d: days[days.index(d) - 1] for d in window if days.index(d) > 0}
    if len(previous) != len(window):
        errors.append("calendar_lookback_too_short")
        return _finish(h_start=start_day, h_end=end_day, days=window, d1_sha=d1_sha, d1_src=d1_src, not_received=[])

    # Re-collect every trading day in the historical window from PG (as_of=None enforces finalized evening-chain root).
    pg_paper_rows = collector.paper_days(window, previous, as_of=None, preserved=None)
    pg_net_rows = collector.net_excess_days(window, previous, preserved=None)
    not_received = [collector._not_received_by_day[d] for d in sorted(collector._not_received_by_day)]

    d1_paper_by_day, d1_paper_errs = _index_receipt_rows_by_date(d1_evidence.get("paper_days"), "paper_days")
    d1_net_by_day, d1_net_errs = _index_receipt_rows_by_date(d1_evidence.get("net_excess_days"), "net_excess_days")
    errors.extend(d1_paper_errs)
    errors.extend(d1_net_errs)

    pg_paper_by_day = {r["date"]: r for r in pg_paper_rows}
    pg_net_by_day = {r["date"]: r for r in pg_net_rows}
    identity_fields = tuple(policy["paper"]["identity_fields"])

    # A D1 day the current calendar no longer lists (e.g. a holiday key added later) would never be compared.
    for day in sorted((set(d1_paper_by_day) | set(d1_net_by_day)) - set(window)):
        if start_day <= day <= end_day:
            mismatches.append({
                "date": day, "gate": "calendar", "field": "trading_day", "d1_value": True, "pg_value": False,
            })

    # 4. Day-by-day and gate-by-gate comparison.
    for day in window:
        day_gate_status: dict[str, str] = {
            "G1_identity": "PASS",
            "G2_health": "PASS",
            "G4_net_excess": "PASS",
        }
        day_failed = False

        def _record_mismatch(gate_name: str, field: str, d1_val: Any, pg_val: Any) -> None:
            nonlocal day_failed
            day_failed = True
            day_gate_status[gate_name] = "FAIL"
            mismatches.append({
                "date": day,
                "gate": gate_name,
                "field": field,
                "d1_value": d1_val,
                "pg_value": pg_val,
            })

        if day in collector._not_received_by_day:
            info = collector._not_received_by_day[day]
            _record_mismatch(
                "collection",
                "not_received",
                "received",
                f"not_received:{','.join(info.get('reasons') or ())}",
            )

        # G1_identity
        d1_p = d1_paper_by_day.get(day)
        pg_p = pg_paper_by_day.get(day)
        if d1_p is None or pg_p is None:
            _record_mismatch("G1_identity", "paper_day_present", d1_p is not None, pg_p is not None)
            _record_mismatch("G2_health", "health_present", d1_p is not None, pg_p is not None)
        else:
            d1_id = d1_p.get("identity") if isinstance(d1_p.get("identity"), Mapping) else None
            pg_id = pg_p.get("identity") if isinstance(pg_p.get("identity"), Mapping) else None
            if d1_id is None or pg_id is None:
                _record_mismatch("G1_identity", "identity", d1_id, pg_id)
            else:
                all_id_keys = list(dict.fromkeys([*identity_fields, *d1_id.keys(), *pg_id.keys()]))
                for field in all_id_keys:
                    d1_v, pg_v = d1_id.get(field), pg_id.get(field)
                    if d1_v is None or pg_v is None or not _parity_values_match(d1_v, pg_v):
                        _record_mismatch("G1_identity", field, d1_v, pg_v)

            # G2_health (all DB-sourced counters)
            d1_h = d1_p.get("health") if isinstance(d1_p.get("health"), Mapping) else None
            pg_h = pg_p.get("health") if isinstance(pg_p.get("health"), Mapping) else None
            if d1_h is None or pg_h is None:
                _record_mismatch("G2_health", "health", d1_h, pg_h)
            else:
                extra = sorted((set(d1_h) | set(pg_h)) - set(COLLECTED_HEALTH_FIELDS) - set(UNDEFINED_HEALTH))
                for field in (*COLLECTED_HEALTH_FIELDS, *extra):
                    d1_v, pg_v = d1_h.get(field), pg_h.get(field)
                    if d1_v is None or pg_v is None or not _parity_values_match(d1_v, pg_v):
                        _record_mismatch("G2_health", field, d1_v, pg_v)

        # G4_net_excess
        d1_n = d1_net_by_day.get(day)
        pg_n = pg_net_by_day.get(day)
        if d1_n is None or pg_n is None:
            _record_mismatch("G4_net_excess", "net_excess_day_present", d1_n is not None, pg_n is not None)
        else:
            # gross_excess absent on both sides means the benchmark columns were never compared: that is a FAIL too.
            for field in NET_EXCESS_COMPARE_FIELDS:
                d1_v, pg_v = d1_n.get(field), pg_n.get(field)
                if d1_v is None or pg_v is None or not _parity_values_match(d1_v, pg_v):
                    _record_mismatch("G4_net_excess", field, d1_v, pg_v)

        per_day_status[day] = {
            "status": "FAIL" if day_failed else "PASS",
            "gates": day_gate_status,
        }

    return _finish(
        h_start=start_day,
        h_end=end_day,
        days=window,
        d1_sha=d1_sha,
        d1_src=d1_src,
        not_received=not_received,
    )


def _live_sources() -> tuple[Query, KvGet]:
    sys.path.insert(0, str(ROOT / "ml-controller"))
    from services import kv_client

    def _kv_get(key: str) -> Any:
        return kv_client.get(key, strict=True)

    reader = live_db.RoutedReadOnlyDbReader(COLLECTOR_DOMAINS, kv_get=_kv_get)
    return reader, _kv_get


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--calendar-start", default=None,
                        help="defaults to manual.slice_a_identity.first_paper_day; raises if different")
    parser.add_argument("--manual", required=True, type=Path)
    parser.add_argument("--signal", type=Path)
    parser.add_argument("--account-scope", default=None)
    parser.add_argument("--policy", default=gate.DEFAULT_POLICY, type=Path)
    parser.add_argument("--prior-evidence", default=None, type=Path,
                        help="existing pre-cutover evidence JSON whose records <= --preserve-through are preserved untouched")
    parser.add_argument("--preserve-through", default=None,
                        help="YYYY-MM-DD cutoff (defaults to prior-evidence.as_of) for preserving prior records without recalculating")
    parser.add_argument("--verify-history-against-d1", default=None, type=Path,
                        help="read-only post-cutover parity check: re-collect pre-cutover history from Cloud SQL (PG) ONLY and compare day-by-day & gate-by-gate against this D1 receipt")
    parser.add_argument("--history-start", default=None,
                        help=f"YYYY-MM-DD start of historical PG vs D1 comparison window (default {HISTORY_PARITY_START})")
    parser.add_argument("--history-end", default=None,
                        help=f"YYYY-MM-DD end of historical PG vs D1 comparison window (default {HISTORY_PARITY_END})")
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args(argv)
    if (args.history_start is not None or args.history_end is not None) and args.verify_history_against_d1 is None:
        parser.error("--history-start/--history-end require --verify-history-against-d1")
    if args.verify_history_against_d1 is not None and args.prior_evidence is not None:
        parser.error("--verify-history-against-d1 cannot be combined with --prior-evidence")

    policy = gate.validate_policy(gate._strict_json(args.policy.read_text(encoding="utf-8")))
    manual = gate._strict_json(args.manual.read_text(encoding="utf-8"))
    if args.account_scope is not None:
        manual = {**manual, "account_scope": args.account_scope}

    if args.verify_history_against_d1 is not None:
        d1_evidence = gate._strict_json(args.verify_history_against_d1.read_text(encoding="utf-8"))
        query, kv_get = _live_sources()
        try:
            report = verify_history_against_d1(
                policy=policy,
                manual=manual,
                d1_evidence=d1_evidence,
                query=query,
                kv_get=kv_get,
                now=datetime.now(timezone.utc),
                history_start=args.history_start,
                history_end=args.history_end,
            )
        finally:
            if hasattr(query, "close") and callable(getattr(query, "close")):
                query.close()
        text = json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False)
        args.out.write_text(text + "\n", encoding="utf-8")
        print(json.dumps({
            "out": str(args.out),
            "sha256": hashlib.sha256(text.encode()).hexdigest(),
            "overall": report["overall"],
            "history_start": report["history_start"],
            "history_end": report["history_end"],
            "days_checked": report["days_checked"],
            "d1_queries_executed": report["d1_queries_executed"],
            "pg_queries_executed": report["pg_queries_executed"],
            "mismatch_count": report["mismatch_count"],
            "mismatches": report["mismatches"],
            "errors": report["errors"],
        }, ensure_ascii=False, indent=2))
        return 0 if report["overall"] == "PASS" else 1

    signal = gate._strict_json(args.signal.read_text(encoding="utf-8")) if args.signal else None
    prior_evidence = (
        gate._strict_json(args.prior_evidence.read_text(encoding="utf-8"))
        if args.prior_evidence is not None
        else None
    )
    query, kv_get = _live_sources()
    try:
        collector = Collector(
            policy=policy,
            manual=manual,
            signal=signal,
            query=query,
            kv_get=kv_get,
            now=datetime.now(timezone.utc),
            prior_evidence=prior_evidence,
            preserve_through=args.preserve_through,
        )
        cal_start = gate._day(args.calendar_start, "calendar_start") if args.calendar_start is not None else None
        evidence = collector.collect(cal_start)
    finally:
        if hasattr(query, "close") and callable(getattr(query, "close")):
            query.close()
    text = json.dumps(evidence, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False)
    args.out.write_text(text + "\n", encoding="utf-8")
    print(json.dumps({
        "out": str(args.out),
        "sha256": hashlib.sha256(text.encode()).hexdigest(),
        "data_source": evidence["data_source"],
        "domain_sources": evidence["domain_sources"],
        "collection_status": evidence["collection_status"],
        "not_received_days": evidence["not_received_days"],
        "gaps": collector.gaps,
    }, ensure_ascii=False, indent=2))
    return 0 if evidence["collection_status"] == "ok" and not evidence["not_received_days"] else 1


if __name__ == "__main__":
    sys.exit(main())
