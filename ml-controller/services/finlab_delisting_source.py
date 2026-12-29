"""FinLab delisting announcements source and deterministic exclusion classifier.

Card #1014 (SPEC §B.1 / §B.2):
- Primary source: FinLab `delisting_announcements` (covers both TWSE `sii` and TPEX `otc`
  with exact `公告日期`, `終止日期`, `市場別`, and `主旨`).
- Optional transfer cross-check: FinLab `delisted_companies_otc` (`下櫃轉上市 == 'Y'`).
- Optional ETF supplement: FinLab `security_termination_events`.
- Exclusions (SPEC §B.2):
  1. OTC <-> TWSE / emerging market transfers (`上櫃轉上市`, `上市轉上櫃`, etc.) -> `excluded_transfer`
  2. Renames, ticker changes, holding-company ticker conversions (`改名`, `更名`, `換代號`,
     `轉換為...投資控股`) -> `excluded_rename_or_ticker_change`
  3. Ambiguous or omnibus notices where this symbol cannot be confirmed as delisting ->
     `ambiguous_notify_only` (NEVER auto-sell, notify only).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
import re
from typing import Any, Callable, Mapping, Sequence

SYMBOL_RE = re.compile(r"^\d{4,6}(?:[A-Z][A-Z0-9]?)?$")
ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

TRANSFER_SUBJECT_RE = re.compile(
    r"(?:"
    r"上櫃轉上市|上市轉上櫃|興櫃轉上市|興櫃轉上櫃|"
    r"(?:下櫃|上櫃|興櫃)轉上市|(?:下市|上市|興櫃)轉上櫃|"
    r"轉上市買賣|轉上櫃買賣|轉上市掛牌|轉上櫃掛牌|申請轉上市|申請轉上櫃|"
    r"因於臺灣證券交易所(?:創新板)?上市而申請終止|"
    r"創新板轉(?:列)?一般板|一般板轉(?:列)?創新板"
    r")"
)

RENAME_OR_TICKER_CHANGE_RE = re.compile(
    r"(?:"
    r"更名|改名|變更公司名稱|變更簡稱|名稱變更|"
    r"換代號|變更(?:證券|股票)?代號|代號變更|"
    r"轉換為[^。；，]*投資控股|"
    r"投資控股[^。；]*開始在[^。；]*買賣|"
    r"換發新股票(?:上市|上櫃)買賣"
    r")"
)

DELISTING_AFFIRMATIVE_RE = re.compile(
    r"(?:"
    r"終止上市|終止上櫃|終止櫃檯買賣|終止在證券商營業處(?:所買賣|\.\.\.)|終止櫃買|"
    r"終止其?(?:上市|上櫃|原上市)?有價證券|下市|下櫃|"
    # FinLab truncates TPEX delisting subjects at ~80 chars with `...`:
    # e.g. `...自115年9月23日起停止櫃檯買賣，並自115年10月1日...` or `...起終止櫃...`
    r"停止(?:櫃檯|在證券商營業處所)買賣[，,](?:並?自|\.\.\.)|"
    r"(?:起|日)終(?:止(?:櫃|在|上|市)?)?\.\.\."
    r")"
)

# CR r4 (SA 3-stage rule) for subjects containing both delisting wording and a revoke verb:
# 1. No revoke verb (or exact literal Rule-4 phrase below) -> normal delisting check.
# 2. Clear revocation of the delisting itself -> `subject_delisting_revoked` (unblock, no auto-sell).
# 3. Revoke verb present alongside delisting wording, not matching (2) -> `subject_delisting_revoke_ambiguous`
#    (keep buy-block, no auto-sell, daily Discord alert to Wei, never cancel earlier confirmed delisting).
DELISTING_REVOKE_VERB_RE = re.compile(r"(?:撤銷|撤回|廢止|取消|暫緩|停止執行)")

# Rule 4 explicit literal allowlist (no loose negative lookaheads): phrases where the revoke verb
# clearly targets public issuance / company registration rather than revoking the delisting itself.
CONFIRMED_DELISTING_WITH_REVOKE_VERB_PHRASES: tuple[str, ...] = (
    "撤銷公開發行並終止上市",
    "撤銷公開發行並終止上櫃",
    "撤銷公開發行並終止櫃檯買賣",
    "撤銷公司登記，終止上市",
    "撤銷公司登記，終止上櫃",
    "終止上市暨公開發行一併撤銷",
    "終止上櫃暨公開發行一併撤銷",
)

# Stage 2: verb directly next to delisting wording (at most prior-notice prefix + company name & code
# + optional share modifier in between), or "終止上市...案/處分/公告" directly followed by the verb.
DELISTING_REVOKED_RE = re.compile(
    r"(?:撤銷|撤回|廢止|取消|暫緩|停止執行)"
    r"(?:(?:原|本公司(?:\d{2,4}年\d{1,2}月\d{1,2}日)?)公告之?)?"
    r"(?:[^，,、；;。暨並且而（(]{1,30}[（(](?:(?:公司|證券|股票)?代號[：:\s]*)?\d{4,6}(?:[A-Z][A-Z0-9]?)?(?:[，,][^）)]{0,20})?[）)])?"
    r"之?(?:其|該)?(?:普通股|上[市櫃]之?|原上市)?(?:有價證券)?"
    r"(?:終止其?(?:上市|上櫃|櫃檯買賣|櫃買|在證券商(?:營業處所)?買賣|買賣|有價證券)|下市|下櫃)"
    r"|(?:終止其?(?:上市|上櫃|櫃檯買賣|櫃買|在證券商(?:營業處所)?買賣|買賣|有價證券)|下市|下櫃)"
    r"之?(?:申請)?(?:乙案|一案|案|處分|公告|作業|程序)[，,]?"
    r"(?:業經|已經|已|經|予|予以|應予)?"
    r"(?:撤銷|撤回|廢止|取消|暫緩|停止執行)(?:確定|公告|案)?(?=$|[\s；;。，,、）)])"
)

DELISTING_REVOKED_REASON = "subject_delisting_revoked"
DELISTING_REVOKE_AMBIGUOUS_REASON = "subject_delisting_revoke_ambiguous"

NON_DELISTING_ONLY_ACTION_RE = re.compile(
    r"(?:變更交易方[法式]|恢復普通交易|恢復交易|處置事由|列為處置)"
)

SUBJECT_SYMBOL_RE = re.compile(r"(?:(?:公司|證券|股票)?代號[：:\s]*|[（(])(\d{4,6}(?:[A-Z][A-Z0-9]?)?)(?=[）)\s，、；。]|$)")

# An OTC notice that mentions TWSE listing in words we do not know may be an OTC->TWSE move: never auto-sell it.
OTC_LISTING_MENTION_RE = re.compile(r"證券交易所|集中交易市場|(?<!終止)上市")

OTC_TRANSFER_WINDOW_DAYS = 45
REQUIRED_DELISTING_COLUMNS = frozenset({"公告日期", "終止日期", "市場別", "主旨"})


class DelistingSourceError(RuntimeError):
    """Raised when the FinLab delisting source is unavailable or malformed."""


@dataclass(frozen=True)
class ClassifiedDelistingAnnouncement:
    symbol: str
    market: str
    announcement_date: str | None
    termination_date: str | None
    subject: str
    classification: str
    classification_reason: str
    source_dataset: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "market": self.market,
            "announcement_date": self.announcement_date,
            "termination_date": self.termination_date,
            "subject": self.subject,
            "classification": self.classification,
            "classification_reason": self.classification_reason,
            "source_dataset": self.source_dataset,
        }


def clean_symbol(value: Any) -> str:
    text = str(value or "").strip().upper()
    return text if len(text) <= 6 and SYMBOL_RE.fullmatch(text) else ""


def normalize_market(value: Any) -> str:
    raw = str(value or "").strip().lower()
    if raw in {"sii", "tse", "twse", "listed", "上市"}:
        return "LISTED"
    if raw in {"otc", "tpex", "上櫃"}:
        return "OTC"
    return "UNKNOWN"


def normalize_iso_date(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    text = str(value).strip()
    if not text or text.lower() in {"nat", "nan", "none", "null"}:
        return None
    candidate = text[:10]
    if not ISO_DATE_RE.fullmatch(candidate):
        return None
    try:
        date.fromisoformat(candidate)
    except ValueError:
        return None
    return candidate


def _days_between(a: str, b: str) -> int:
    return abs((date.fromisoformat(a) - date.fromisoformat(b)).days)


def _omnibus_symbol_clause_lacks_delisting(symbol: str, subject: str) -> bool:
    """Detect omnibus notices mentioning multiple stocks where this symbol's own clause is NOT delisting.

    Real FinLab example: 2019-05-02 notice mentioning 910482 (繼續列為變更交易方法),
    910708 (終止上市), and 910861 (恢復普通交易方法).
    """
    codes = list(dict.fromkeys(m.group(1).upper() for m in SUBJECT_SYMBOL_RE.finditer(subject)))
    if len(codes) < 2 or symbol not in codes:
        return False
    clauses = [part.strip() for part in re.split(r"[、；。]", subject) if part.strip()]
    if len(clauses) < 2:
        return False
    own_clauses = [c for c in clauses if symbol in c]
    if not own_clauses:
        return False
    if any(DELISTING_AFFIRMATIVE_RE.search(c) for c in own_clauses):
        return False
    other_delisting = any(
        DELISTING_AFFIRMATIVE_RE.search(c) and any(code != symbol and code in c for code in codes)
        for c in clauses
    )
    if other_delisting and any(NON_DELISTING_ONLY_ACTION_RE.search(c) for c in own_clauses):
        return True
    return False


def classify_delisting_announcement(
    *,
    symbol: Any,
    market: Any,
    announcement_date: Any,
    termination_date: Any,
    subject: Any,
    source_dataset: str = "finlab.delisting_announcements",
    otc_transfer_dates: Mapping[str, Sequence[str]] | None = None,
    otc_registry_available: bool = True,
) -> ClassifiedDelistingAnnouncement:
    """Classify one delisting announcement deterministically per SPEC §B.2."""
    sym = clean_symbol(symbol)
    mkt = normalize_market(market)
    ann_date = normalize_iso_date(announcement_date)
    term_date = normalize_iso_date(termination_date)
    subj = re.sub(r"\s+", " ", str(subject or "")).strip()

    if not sym:
        return ClassifiedDelistingAnnouncement(
            symbol="",
            market=mkt,
            announcement_date=ann_date,
            termination_date=term_date,
            subject=subj,
            classification="ambiguous_notify_only",
            classification_reason="invalid_symbol",
            source_dataset=source_dataset,
        )

    if not ann_date or not term_date or term_date < ann_date:
        return ClassifiedDelistingAnnouncement(
            symbol=sym,
            market=mkt,
            announcement_date=ann_date,
            termination_date=term_date,
            subject=subj,
            classification="ambiguous_notify_only",
            classification_reason="invalid_or_missing_dates",
            source_dataset=source_dataset,
        )

    # Rule 1a: OTC -> TWSE transfer cross-check from FinLab delisted_companies_otc (下櫃轉上市 == 'Y').
    if otc_transfer_dates and sym in otc_transfer_dates:
        for transfer_date in otc_transfer_dates[sym]:
            norm_tr = normalize_iso_date(transfer_date)
            if norm_tr and _days_between(norm_tr, term_date) <= OTC_TRANSFER_WINDOW_DAYS:
                return ClassifiedDelistingAnnouncement(
                    symbol=sym,
                    market=mkt,
                    announcement_date=ann_date,
                    termination_date=term_date,
                    subject=subj,
                    classification="excluded_transfer",
                    classification_reason="otc_to_twse_transfer_registry",
                    source_dataset=source_dataset,
                )

    if not subj:
        return ClassifiedDelistingAnnouncement(
            symbol=sym,
            market=mkt,
            announcement_date=ann_date,
            termination_date=term_date,
            subject=subj,
            classification="ambiguous_notify_only",
            classification_reason="missing_subject",
            source_dataset=source_dataset,
        )

    # Rule 1b: Market transfer wording in subject (`上櫃轉上市`, `上市轉上櫃`, etc.).
    if TRANSFER_SUBJECT_RE.search(subj):
        return ClassifiedDelistingAnnouncement(
            symbol=sym,
            market=mkt,
            announcement_date=ann_date,
            termination_date=term_date,
            subject=subj,
            classification="excluded_transfer",
            classification_reason="subject_market_transfer",
            source_dataset=source_dataset,
        )

    # Rule 2: Rename / ticker change / holding-company conversion continuing listing under a new ticker.
    if RENAME_OR_TICKER_CHANGE_RE.search(subj):
        return ClassifiedDelistingAnnouncement(
            symbol=sym,
            market=mkt,
            announcement_date=ann_date,
            termination_date=term_date,
            subject=subj,
            classification="excluded_rename_or_ticker_change",
            classification_reason="subject_rename_or_ticker_change",
            source_dataset=source_dataset,
        )

    # Rule 2b (Stage 2): explicit revocation of the delisting itself -> unblock & no auto-sell.
    if DELISTING_REVOKED_RE.search(subj):
        return ClassifiedDelistingAnnouncement(
            symbol=sym,
            market=mkt,
            announcement_date=ann_date,
            termination_date=term_date,
            subject=subj,
            classification="ambiguous_notify_only",
            classification_reason=DELISTING_REVOKED_REASON,
            source_dataset=source_dataset,
        )

    # Rule 3a: Must explicitly state delisting / termination of listing/OTC trading.
    if not DELISTING_AFFIRMATIVE_RE.search(subj):
        return ClassifiedDelistingAnnouncement(
            symbol=sym,
            market=mkt,
            announcement_date=ann_date,
            termination_date=term_date,
            subject=subj,
            classification="ambiguous_notify_only",
            classification_reason="subject_missing_delisting_phrase",
            source_dataset=source_dataset,
        )

    # Rule 3b: Omnibus notice guard (another stock is delisting, this symbol only changed trading method).
    if _omnibus_symbol_clause_lacks_delisting(sym, subj):
        return ClassifiedDelistingAnnouncement(
            symbol=sym,
            market=mkt,
            announcement_date=ann_date,
            termination_date=term_date,
            subject=subj,
            classification="ambiguous_notify_only",
            classification_reason="omnibus_notice_symbol_clause_not_delisting",
            source_dataset=source_dataset,
        )

    # Rule 3b2 (Stage 3 + Rule 4 literal exception): revoke verb co-occurs with delisting wording
    # without matching Stage 2 or an explicit literal Rule-4 phrase -> keep buy-block, no auto-sell, notify daily.
    subj_for_revoke_check = subj
    for phrase in CONFIRMED_DELISTING_WITH_REVOKE_VERB_PHRASES:
        if phrase in subj_for_revoke_check:
            subj_for_revoke_check = subj_for_revoke_check.replace(phrase, "")
    if DELISTING_REVOKE_VERB_RE.search(subj_for_revoke_check):
        return ClassifiedDelistingAnnouncement(
            symbol=sym,
            market=mkt,
            announcement_date=ann_date,
            termination_date=term_date,
            subject=subj,
            classification="ambiguous_notify_only",
            classification_reason=DELISTING_REVOKE_AMBIGUOUS_REASON,
            source_dataset=source_dataset,
        )

    # Rule 3c: OTC notices we cannot prove are NOT an OTC->TWSE move are notify-only (SPEC §B.2).
    if mkt != "LISTED":
        otc_reason = None
        if OTC_LISTING_MENTION_RE.search(subj):
            otc_reason = "otc_subject_mentions_listing"
        elif not otc_registry_available:
            otc_reason = "otc_transfer_registry_unavailable"
        if otc_reason:
            return ClassifiedDelistingAnnouncement(
                symbol=sym,
                market=mkt,
                announcement_date=ann_date,
                termination_date=term_date,
                subject=subj,
                classification="ambiguous_notify_only",
                classification_reason=otc_reason,
                source_dataset=source_dataset,
            )

    return ClassifiedDelistingAnnouncement(
        symbol=sym,
        market=mkt,
        announcement_date=ann_date,
        termination_date=term_date,
        subject=subj,
        classification="confirmed_delisting",
        classification_reason="confirmed_delisting_subject",
        source_dataset=source_dataset,
    )


def extract_otc_transfer_dates(frame: Any) -> dict[str, list[str]]:
    """Extract `{symbol: [termination_date, ...]}` for rows with `下櫃轉上市 == 'Y'`."""
    out: dict[str, list[str]] = {}
    if frame is None or not hasattr(frame, "columns"):
        return out
    cols = set(str(c) for c in frame.columns)
    if "下櫃轉上市" not in cols or "終止上櫃日期" not in cols:
        return out
    sym_col = "stock_id" if "stock_id" in cols else ("symbol" if "symbol" in cols else None)
    if not sym_col:
        return out
    for _, row in frame.iterrows():
        flag = str(row.get("下櫃轉上市") or "").strip().upper()
        if flag != "Y":
            continue
        sym = clean_symbol(row.get(sym_col))
        term = normalize_iso_date(row.get("終止上櫃日期"))
        if sym and term:
            out.setdefault(sym, []).append(term)
    return out


def normalize_delisting_frames(
    delisting_frame: Any,
    *,
    otc_delisted_frame: Any = None,
    etf_termination_frame: Any = None,
    since_date: str | None = None,
    observed_at: datetime | None = None,
) -> dict[str, Any]:
    """Validate and classify FinLab delisting DataFrames into a JSON-ready payload."""
    if delisting_frame is None or not hasattr(delisting_frame, "columns"):
        raise DelistingSourceError("finlab_delisting_announcements_missing")
    cols = set(str(c) for c in delisting_frame.columns)
    sym_col = "stock_id" if "stock_id" in cols else ("symbol" if "symbol" in cols else None)
    missing_cols = sorted(REQUIRED_DELISTING_COLUMNS - cols)
    if not sym_col:
        missing_cols.append("stock_id|symbol")
    if missing_cols:
        raise DelistingSourceError(f"finlab_delisting_schema_missing:{','.join(missing_cols)}")
    # The dataset holds years of history: no usable row means a broken source, not "no delistings" (SPEC §B.6).
    if not any(
        clean_symbol(row.get(sym_col)) and normalize_iso_date(row.get("公告日期")) and normalize_iso_date(row.get("終止日期"))
        for _, row in delisting_frame.iterrows()
    ):
        raise DelistingSourceError("finlab_delisting_announcements_empty")

    otc_transfers = extract_otc_transfer_dates(otc_delisted_frame)
    items: list[ClassifiedDelistingAnnouncement] = []
    seen: set[tuple[str, str, str, str]] = set()

    def _consume(frame: Any, dataset_name: str, require_symbol_col: str) -> None:
        for _, row in frame.iterrows():
            classified = classify_delisting_announcement(
                symbol=row.get(require_symbol_col),
                market=row.get("市場別"),
                announcement_date=row.get("公告日期"),
                termination_date=row.get("終止日期"),
                subject=row.get("主旨"),
                source_dataset=dataset_name,
                otc_transfer_dates=otc_transfers,
                otc_registry_available=bool(otc_transfers),
            )
            if not classified.symbol:
                continue
            if since_date and classified.announcement_date and classified.announcement_date < since_date:
                if not classified.termination_date or classified.termination_date < since_date:
                    continue
            dedup_key = (
                classified.symbol,
                classified.announcement_date or "",
                classified.termination_date or "",
                classified.classification,
            )
            if dedup_key in seen:
                continue
            seen.add(dedup_key)
            items.append(classified)

    _consume(delisting_frame, "finlab.delisting_announcements", sym_col)

    etf_merged = False
    if etf_termination_frame is not None and hasattr(etf_termination_frame, "columns"):
        etf_cols = set(str(c) for c in etf_termination_frame.columns)
        etf_sym_col = "stock_id" if "stock_id" in etf_cols else ("symbol" if "symbol" in etf_cols else None)
        if etf_sym_col and REQUIRED_DELISTING_COLUMNS.issubset(etf_cols):
            _consume(etf_termination_frame, "finlab.security_termination_events", etf_sym_col)
            etf_merged = True

    items.sort(
        key=lambda r: (r.announcement_date or "", r.termination_date or "", r.symbol),
        reverse=True,
    )
    counts: dict[str, int] = {
        "total": len(items),
        "confirmed_delisting": 0,
        "excluded_transfer": 0,
        "excluded_rename_or_ticker_change": 0,
        "ambiguous_notify_only": 0,
    }
    for item in items:
        counts[item.classification] = counts.get(item.classification, 0) + 1

    ts = (observed_at or datetime.now(timezone.utc)).isoformat()
    return {
        "schema_version": "finlab-delisting-announcements-v1",
        "source": "finlab.delisting_announcements",
        "fetched_at": ts,
        "otc_transfer_cross_check": bool(otc_transfers),
        "otc_transfer_symbol_count": len(otc_transfers),
        "etf_terminations_merged": etf_merged,
        "counts": counts,
        "announcements": [item.to_dict() for item in items],
    }


def fetch_finlab_delisting_announcements(
    *,
    since_date: str | None = None,
    getter: Callable[..., Any] | None = None,
    clock: Callable[[], datetime] | None = None,
) -> dict[str, Any]:
    """Fetch fresh delisting announcements from FinLab (fail-closed on primary failure)."""
    if getter is None:
        from finlab import data
        from finlab.auth import get_session
        from services.finlab_auth import finlab_session_auth_available

        if not finlab_session_auth_available() and get_session() is None:
            raise DelistingSourceError("finlab_delisting_auth_missing")

        def _finlab_get(name: str) -> Any:
            return data.get(name, force_download=True, save_to_storage=False)

        getter = _finlab_get

    try:
        delisting_frame = getter("delisting_announcements")
    except Exception as exc:
        raise DelistingSourceError(f"finlab_delisting_fetch_failed:{type(exc).__name__}:{str(exc)[:160]}") from exc

    otc_frame = None
    try:
        otc_frame = getter("delisted_companies_otc")
    except Exception:
        otc_frame = None

    etf_frame = None
    try:
        etf_frame = getter("security_termination_events")
    except Exception:
        etf_frame = None

    return normalize_delisting_frames(
        delisting_frame,
        otc_delisted_frame=otc_frame,
        etf_termination_frame=etf_frame,
        since_date=since_date,
        observed_at=(clock() if clock else None),
    )
