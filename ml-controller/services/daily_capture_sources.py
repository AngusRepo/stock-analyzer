"""Bind daily root inputs before either formal or private-slate features are built."""
import hashlib,json,logging,math,os,re
from datetime import datetime,timezone
from services.paired_nav_journal import digest
from services.payload_builder import _read_frozen_payload_sources
from services.training_price_capture import (load_training_price_capture,
    load_training_institutional_capture,load_training_market_cap_capture)

logger = logging.getLogger(__name__)
_ORDINARY_STOCK_RE = re.compile(r"^\d{4}$")


def _is_ordinary_stock_symbol(symbol: str) -> bool:
    s = str(symbol or "").strip()
    return bool(_ORDINARY_STOCK_RE.match(s)) and not s.startswith("00")


def _sha256_symbol_set(symbols) -> str:
    canonical = json.dumps(sorted({str(s).strip() for s in symbols if str(s or "").strip()}), separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _parse_symbol_list(raw) -> list[str]:
    if isinstance(raw, list):
        return sorted({str(x).strip() for x in raw if str(x or "").strip()})
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, list):
                return sorted({str(x).strip() for x in parsed if str(x or "").strip()})
        except Exception:
            return []
    return []


CHIP_RECONCILE_EVENT_DOMAIN = "chip_institutional_reconcile_v1"


def _fetch_ops_chip_reconcile_row(decision_date: str) -> dict | None:
    """Read latest chip_institutional_reconcile_v1 receipt from ops observability_events.

    Aligned with Worker PR-A (#703 N3): if the latest receipt is `unreconciled`, inspect older rows
    on the same decision_date so a transient official outage never lifts an active `retrying` /
    `partial_excluded` exclusion unless an explicit `ok` receipt superseded it.
    """
    if not (os.environ.get("CF_ACCOUNT_ID") and os.environ.get("CF_API_TOKEN")):
        return None
    try:
        from services.d1_domain_client import DomainD1Client, D1DataDomain
        rows = DomainD1Client(D1DataDomain.OPS).query(
            "SELECT date, status, evidence "
            "FROM observability_events "
            "WHERE domain = ? AND date = ? "
            "ORDER BY id DESC LIMIT 20",
            [CHIP_RECONCILE_EVENT_DOMAIN, decision_date],
        )
        if not rows:
            return None

        def _parse_row(raw_row: dict) -> dict:
            ev = raw_row.get("evidence")
            parsed = json.loads(ev) if isinstance(ev, str) and ev.strip() else (ev if isinstance(ev, dict) else {})
            return {
                "business_date": parsed.get("business_date") or raw_row.get("date") or decision_date,
                "status": parsed.get("status") or raw_row.get("status") or "",
                "attempt": parsed.get("attempt") or 1,
                "official_absent_symbols": parsed.get("official_absent_symbols") or [],
                "excluded_symbols": parsed.get("excluded_symbols") or [],
                "official_sha256": parsed.get("official_sha256") or "",
                "canonical_sha256": parsed.get("canonical_sha256") or "",
            }

        latest = _parse_row(rows[0])
        if latest["status"] == "unreconciled":
            for older_raw in rows[1:]:
                older = _parse_row(older_raw)
                if older["status"] == "ok":
                    break
                if older["status"] in ("retrying", "partial_excluded") and older["excluded_symbols"]:
                    latest = {
                        **latest,
                        "status": older["status"],
                        "excluded_symbols": older["excluded_symbols"],
                        "official_absent_symbols": latest["official_absent_symbols"] or older["official_absent_symbols"],
                    }
                    break
        return latest
    except Exception as exc:
        logger.warning("[daily-capture-chip-reconcile] ops D1 lookup skipped for %s: %s", decision_date, exc)
        return None


def _send_chip_reconcile_alert(context: str, message: str) -> bool:
    try:
        from services.discord_alert import alert_error
        return bool(alert_error(context, message))
    except Exception as exc:
        logger.warning("[daily-capture-chip-reconcile] alert dispatch failed: %s", exc)
        return False


def _full_capture_present_ordinary_symbols(bucket, *, price_capture: dict, decision_date: str) -> list[str] | None:
    """Read ordinary symbols with non-null foreign_net or trust_net on decision_date from the full-market parquet."""
    try:
        import io
        import polars as pl
        manifest_path = str((price_capture or {}).get("capture_manifest_path") or "")
        if "/daily_price_full_vintage/" not in manifest_path:
            return None
        root = manifest_path.rsplit("/daily_price_full_vintage/", 1)[0] + "/chip_diversity_full_vintage"
        present: set[str] = set()
        for field in ("foreign_net", "trust_net"):
            raw = bucket.blob(f"{root}/{field}.parquet").download_as_bytes()
            wide = pl.read_parquet(io.BytesIO(raw)).with_columns(pl.col("date").cast(pl.String).str.slice(0, 10))
            day_df = wide.filter(pl.col("date") == decision_date)
            if day_df.is_empty():
                continue
            row = day_df.row(0, named=True)
            for col, val in row.items():
                if col == "date" or val is None:
                    continue
                try:
                    if not math.isfinite(float(val)):
                        continue
                except (TypeError, ValueError):
                    continue
                sym = str(col).strip()
                if _is_ordinary_stock_symbol(sym):
                    present.add(sym)
        return sorted(present)
    except Exception as exc:
        logger.warning("[daily-capture-chip-reconcile] full capture symbol set read skipped for %s: %s", decision_date, exc)
        return None


def reconcile_daily_capture_chips(
    *,
    chips: dict,
    prices_by_id: dict,
    stocks: list[dict],
    decision_date: str,
    receipt: dict | None,
    full_capture_present_symbols: list[str] | None = None,
    alert_fn=None,
) -> dict:
    """Board #38 PR-B: read-only reconcile check on daily GCS institutional capture against Worker ops receipt.

    Per Wei's finalized policy & SA定案:
    - NEVER mutates L3 serving chip values (preserves vendor nulls per training_price_capture contract;
      L3 feature definition fix is scheduled for January monthly retrain with #674).
    - Records `official_absent_observed` as evidence only.
    - Suspended / non-traded (`volume <= 0` or no price row on decision_date): preserved untouched (not excluded).
    - Reconcile-excluded, capture-missing, or capture-extra-vs-official_absent stocks: NEVER fail whole
      ml-predict; exclude ONLY those stocks from today's L3 serving and emit warning + Discord alert listing stock_ids.
    - Never silent: `receipt_unavailable`, `retrying`, `unreconciled`, and `capture_sha256 != canonical_sha256`
      all emit warning + Discord alert and proceed.
    """
    send_alert = alert_fn or _send_chip_reconcile_alert

    def _day_row(sym: str):
        for row in chips.get(sym) or []:
            if str(row.get("date") or "")[:10] == decision_date:
                return row
        return None

    def _traded_on_decision_date(stock_id) -> bool:
        rows = prices_by_id.get(stock_id)
        if rows is None:
            rows = prices_by_id.get(str(stock_id))
        for row in rows or []:
            if str(row.get("date") or "")[:10] == decision_date:
                vol = row.get("volume")
                try:
                    return vol is not None and float(vol) > 0
                except (TypeError, ValueError):
                    return False
        return False

    if full_capture_present_symbols is not None:
        capture_present = [s for s in full_capture_present_symbols if _is_ordinary_stock_symbol(s)]
    else:
        capture_present = []
        for s in stocks:
            sym = str(s.get("symbol") or "").strip()
            if not _is_ordinary_stock_symbol(sym):
                continue
            row = _day_row(sym)
            if row is not None and (row.get("foreign_net") is not None or row.get("trust_net") is not None):
                capture_present.append(sym)
    capture_sha256 = _sha256_symbol_set(capture_present)

    if not isinstance(receipt, dict):
        msg = (
            f"daily-capture chip reconcile for {decision_date}: Worker reconcile receipt unavailable "
            "(missing ops observability_events row or D1 lookup unavailable); proceeding without failing ml-predict"
        )
        logger.warning("[daily-capture-chip-reconcile] %s", msg)
        alert_sent = bool(send_alert("daily-capture-chip-reconcile", msg))
        return {
            "schema_version": "daily-capture-chip-reconcile-v1",
            "decision_date": decision_date,
            "status": "receipt_unavailable",
            "capture_sha256": capture_sha256,
            "official_sha256": "",
            "canonical_sha256": "",
            "sha256_mismatch": False,
            "official_absent_observed": [],
            "excluded_symbols": [],
            "capture_missing_symbols": [],
            "capture_extra_symbols": [],
            "receipt_excluded_symbols": [],
            "alert_sent": alert_sent,
        }

    receipt_status = str(receipt.get("status") or "").strip().lower()
    official_sha256 = str(receipt.get("official_sha256") or "")
    canonical_sha256 = str(receipt.get("canonical_sha256") or "")
    official_absent = set(
        _parse_symbol_list(receipt.get("official_absent_symbols") or receipt.get("official_absent_symbols_json"))
    )
    receipt_excluded = set(
        _parse_symbol_list(receipt.get("excluded_symbols") or receipt.get("excluded_symbols_json"))
    )

    if receipt_status == "unreconciled":
        msg = (
            f"daily-capture chip reconcile for {decision_date}: Worker marked day unreconciled "
            "(official TWSE/TPEx unavailable; background 10/20/40m re-reconcile scheduled); proceeding without failing ml-predict"
        )
        logger.warning("[daily-capture-chip-reconcile] %s", msg)
        alert_sent = bool(send_alert("daily-capture-chip-reconcile", msg))
        return {
            "schema_version": "daily-capture-chip-reconcile-v1",
            "decision_date": decision_date,
            "status": receipt_status,
            "capture_sha256": capture_sha256,
            "official_sha256": official_sha256,
            "canonical_sha256": canonical_sha256,
            "sha256_mismatch": bool(canonical_sha256) and (capture_sha256 != canonical_sha256),
            "official_absent_observed": [],
            "excluded_symbols": [],
            "capture_missing_symbols": [],
            "capture_extra_symbols": [],
            "receipt_excluded_symbols": [],
            "alert_sent": alert_sent,
        }

    official_absent_observed: list[str] = []
    excluded_from_receipt: list[str] = []
    capture_missing: list[str] = []
    capture_extra: list[str] = []

    for s in stocks:
        sym = str(s.get("symbol") or "").strip()
        sid = s.get("id")
        if not sym:
            continue
        traded = _traded_on_decision_date(sid)
        row = _day_row(sym)
        has_inst = row is not None and (row.get("foreign_net") is not None or row.get("trust_net") is not None)

        # Wei 2026-12-17 AQ: immediately exclude pending mismatched symbols during BOTH `retrying` and `partial_excluded`
        # (hard stops and evening chain stay unaffected; lifted automatically when reconcile overwrites receipt with `ok`).
        if sym in receipt_excluded:
            excluded_from_receipt.append(sym)
            continue

        if sym in official_absent and traded:
            if has_inst:
                # Reverse mismatch (N3): capture has institutional values while Worker/official marked official_absent.
                capture_extra.append(sym)
            else:
                # Read-only evidence only (N1): NEVER mutate chips[sym] vendor nulls before Jan retrain.
                official_absent_observed.append(sym)
            continue

        if (
            receipt_status in ("ok", "partial_excluded", "retrying")
            and _is_ordinary_stock_symbol(sym)
            and traded
            and not has_inst
        ):
            capture_missing.append(sym)

    excluded_symbols = sorted(set(excluded_from_receipt) | set(capture_missing) | set(capture_extra))
    sha256_mismatch = bool(canonical_sha256) and (capture_sha256 != canonical_sha256)
    alert_sent = False
    if receipt_status == "retrying" or excluded_symbols or sha256_mismatch:
        parts = []
        if receipt_status == "retrying":
            parts.append(
                "Worker reconcile receipt is in retrying state (background 10/20/40m re-reconcile in progress); "
                "applying immediate exclusion for pending mismatch stocks per Wei AQ until confirmed ok"
            )
        if excluded_symbols:
            parts.append(
                f"excluding {len(excluded_symbols)} stock(s) from L3 serving (ml-predict continues): "
                f"stock_ids=[{','.join(excluded_symbols)}] "
                f"(receipt_excluded={len(excluded_from_receipt)}, capture_missing={len(capture_missing)}, capture_extra={len(capture_extra)})"
            )
        if sha256_mismatch:
            parts.append(
                f"symbol-set sha256 mismatch (capture={capture_sha256[:12]} != canonical={canonical_sha256[:12]})"
            )
        msg = f"daily-capture chip reconcile for {decision_date}: " + "; ".join(parts)
        logger.warning("[daily-capture-chip-reconcile] %s", msg)
        alert_sent = bool(send_alert("daily-capture-chip-reconcile", msg))

    effective_status = (
        "retrying"
        if receipt_status == "retrying"
        else ("partial_excluded" if excluded_symbols else (receipt_status or "ok"))
    )
    return {
        "schema_version": "daily-capture-chip-reconcile-v1",
        "decision_date": decision_date,
        "status": effective_status,
        "capture_sha256": capture_sha256,
        "official_sha256": official_sha256,
        "canonical_sha256": canonical_sha256,
        "sha256_mismatch": sha256_mismatch,
        "official_absent_observed": sorted(official_absent_observed),
        "excluded_symbols": excluded_symbols,
        "capture_missing_symbols": sorted(capture_missing),
        "capture_extra_symbols": sorted(capture_extra),
        "receipt_excluded_symbols": sorted(excluded_from_receipt),
        "alert_sent": alert_sent,
    }


def filter_serving_stocks_by_chip_reconcile(stocks: list[dict], bound_sources: dict | None) -> tuple[list[dict], list[str]]:
    """Return (serving_stocks, excluded_symbols) excluding stocks flagged by chip_reconcile."""
    binding = (bound_sources or {}).get("single_capture_binding") or {}
    reconcile = binding.get("chip_reconcile") or {}
    excluded_set = {str(s).strip() for s in (reconcile.get("excluded_symbols") or []) if str(s or "").strip()}
    if not excluded_set:
        return list(stocks), []
    kept = []
    removed = []
    for s in stocks:
        sym = str(s.get("symbol") or "").strip()
        if sym in excluded_set:
            removed.append(sym)
        else:
            kept.append(s)
    return kept, sorted(set(removed))


def _is_adj_open_null(row) -> bool:
    if not isinstance(row, dict):
        return False
    value = row.get("adj_open")
    if value is None or isinstance(value, bool):
        return True
    try:
        return not math.isfinite(float(value))
    except (TypeError, ValueError):
        return True


def _daily_stock_owners(stocks, decision_date):
    """Restore venue from the exact immutable roster used by feature prep."""
    from routers.retrain_trigger import UniversalRetrainTriggerRequest, _training_stock_rows
    rows = _training_stock_rows(UniversalRetrainTriggerRequest(
        run_date=decision_date, prep_only=True, require_exact_dataset_snapshot=True,
        model_profile_schema_version="active8-release-model-profiles-v4-timexer-price"))
    by_id = {row["id"]: row for row in rows}
    if len(by_id) != len(rows):
        raise ValueError("daily_capture_roster_duplicate")
    owners = []
    for stock in stocks:
        owner = by_id.get(stock["id"])
        if owner is None or owner["symbol"] != stock["symbol"]:
            raise ValueError("daily_capture_roster_identity_mismatch:symbol={} id={} roster={}".format(
                stock.get("symbol"), stock.get("id"), "missing" if owner is None else owner["symbol"]))
        owners.append(dict(owner))
    return owners


def bind_daily_capture_sources(packet, *, capture_source, decision_date, bucket=None, reconcile_receipt=None):
    stocks=packet.get("stocks") or []
    raw=_read_frozen_payload_sources(packet,stocks,decision_date,copy_data=False)
    if (not isinstance(capture_source,dict) or capture_source.get("status")!="ready"
            or capture_source.get("signal_date")!=decision_date):
        raise ValueError("daily_capture_feature_source_required")
    existing=packet.get("single_capture_binding")
    if existing is not None:
        if existing.get("feature_source_digest")!=digest(capture_source):
            raise ValueError("daily_capture_frozen_source_changed")
        return packet
    # Only the new binding mutates the raw maps. A verified existing binding
    # needs no full copy merely to return the same immutable source packet.
    from copy import deepcopy
    raw=deepcopy(raw)
    if bucket is None:
        from services.walk_forward_retrain import _get_bucket
        bucket=_get_bucket()
    if bucket is None:raise ValueError("daily_capture_bucket_missing")
    prefix=capture_source.get("source_gcs_prefix")
    receipt=json.loads(bucket.blob(f"{prefix}/prep/immutable_receipt.json").download_as_bytes())
    unsigned={k:v for k,v in receipt.items() if k!="receipt_checksum"}
    checksum=hashlib.sha256(json.dumps(unsigned,sort_keys=True).encode()).hexdigest()
    if (checksum!=receipt.get("receipt_checksum") or checksum!=capture_source.get("source_receipt_checksum")
            or receipt.get("status")!="ready" or receipt.get("business_date")!=decision_date
            or receipt.get("output_gcs_prefix")!=prefix):
        raise ValueError("daily_capture_feature_receipt_mismatch")
    from services.active_model_policy import daily_price_history_limit
    owners = _daily_stock_owners(stocks, decision_date)
    prices,indicators,price=load_training_price_capture(bucket,
        sequence_gcs_prefix=capture_source.get("sequence_gcs_prefix"),stock_rows=owners,
        prices_lookback=daily_price_history_limit(),run_date=decision_date,
        prior_prices=raw["prices_by_id"],prior_indicators=raw["indicators_by_id"])
    expected=receipt.get("price_capture") or {}
    if any(price.get(k)!=expected.get(k) for k in ("capture_id","capture_manifest_sha256","checksums","sequence_manifest_checksum")):
        raise ValueError("daily_capture_root_feature_price_mismatch")
    # Private/formal pools may differ; their formula owner and recipe must not.
    current_indicator=price.get("indicator_capture") or {}
    expected_indicator=expected.get("indicator_capture") or {}
    if any(not current_indicator.get(k) or current_indicator.get(k)!=expected_indicator.get(k)
           for k in ("recipe","formula_sha256","runner_sha256")):
        raise ValueError("daily_capture_indicator_owner_mismatch")
    chips,institutional=load_training_institutional_capture(bucket,price_capture=price,run_date=decision_date,
        stock_rows=stocks,prices_map=prices,prior_chips=raw["chips_by_sym"])
    resolved_reconcile_receipt = reconcile_receipt if reconcile_receipt is not None else _fetch_ops_chip_reconcile_row(decision_date)
    full_capture_present = (
        _full_capture_present_ordinary_symbols(bucket, price_capture=price, decision_date=decision_date)
        if isinstance(resolved_reconcile_receipt, dict) and resolved_reconcile_receipt.get("canonical_sha256")
        else None
    )
    chip_reconcile = reconcile_daily_capture_chips(
        chips=chips,
        prices_by_id=prices,
        stocks=stocks,
        decision_date=decision_date,
        receipt=resolved_reconcile_receipt,
        full_capture_present_symbols=full_capture_present,
    )
    prior={sid:(misc.get("per_stock_ts") or {}) for sid,misc in raw["misc_by_id"].items()}
    dated,cap=load_training_market_cap_capture(bucket,price_capture=price,stock_rows=stocks,prices_map=prices,prior_ts=prior)
    for name,proof in (("institutional_capture",institutional),("market_cap_capture",cap)):
        expected=receipt.get(name) or {}
        keys=("capture_id","capture_manifest_sha256","checksums") if name=="institutional_capture" else ("capture_id","capture_manifest_sha256","market_value_sha256")
        if any(proof.get(k)!=expected.get(k) for k in keys):raise ValueError("daily_capture_root_feature_aux_mismatch:"+name)
    from services.training_auxiliary_capture import load_training_auxiliary_capture
    from services.daily_inference_composition import load_composition
    composition=load_composition(bucket,price_capture=price,run_date=decision_date)
    dated,chips,auxiliary=load_training_auxiliary_capture(bucket,price_capture=price,stock_rows=stocks,
        prices_map=prices,prior_ts=dated,prior_chips=chips,run_date=decision_date,inference_composition=composition)
    expected=receipt.get("auxiliary_capture") or {}
    if any(auxiliary.get(k)!=expected.get(k) for k in ("capture_id","capture_manifest_sha256")):
        raise ValueError("daily_capture_root_feature_auxiliary_mismatch")
    from services.training_long_sources import bind_long_sources
    dated,chips,long_source=bind_long_sources(bucket,price_capture=price,stock_rows=stocks,
        prices_map=prices,prior_ts=dated,prior_chips=chips,run_date=decision_date,inference_composition=composition)
    expected=receipt.get("long_source_capture") or {}
    if any(long_source.get(name,{}).get("manifest_sha256")!=expected.get(name,{}).get("manifest_sha256") for name in ("broker","holding")):
        raise ValueError("daily_capture_root_feature_long_source_mismatch")
    from services.training_global_capture import read_market_history
    expected=receipt.get("global_capture") or {}
    history,global_capture=read_market_history(bucket,price_capture=price,us_component=expected.get("us_component") or {})
    if global_capture["history_sha256"]!=expected.get("history_sha256"):
        raise ValueError("daily_capture_global_history_mismatch")
    for sid,misc in raw["misc_by_id"].items():misc["per_stock_ts"]=dated.get(sid,{})
    raw.update(prices_by_id=prices,indicators_by_id=indicators,chips_by_sym=chips)
    binding={"schema_version":"daily-single-capture-binding-v1","feature_source_digest":digest(capture_source),
        "stock_owners":owners,"stock_owners_sha256":digest(owners),
        "price_capture":price,"institutional_capture":institutional,"chip_reconcile":chip_reconcile,
        "market_cap_capture":cap,"auxiliary_capture":auxiliary,"long_source_capture":long_source,"global_capture":global_capture,
        "prior_source_checksum":packet["source_checksum"]}
    body={k:v for k,v in packet.items() if k!="source_checksum"}
    body.update(sources=raw,global_market_history=history,single_capture_binding=binding,observed_at=datetime.now(timezone.utc).isoformat())
    body=json.loads(json.dumps(body,allow_nan=False))
    result={**body,"source_checksum":digest(body)}
    _read_frozen_payload_sources(result,stocks,decision_date,copy_data=False)
    return result


def sequences_from_daily_capture(payloads, *, packet, decision_date, target_points):
    """Sequence models and root features consume the same actual adjusted values."""
    if type(target_points) is not int or target_points<=0:raise ValueError("daily_capture_sequence_target_invalid")
    binding=packet.get("single_capture_binding") or {}
    if binding.get("schema_version")!="daily-single-capture-binding-v1":raise ValueError("daily_capture_sequence_binding_required")
    stocks=[{"id":p["stock_id"],"symbol":p["symbol"]} for p in payloads]
    raw=_read_frozen_payload_sources(packet,stocks,decision_date,copy_data=False)
    out=[]
    adj_open_null_count=0
    adj_open_null_symbols=[]
    for p in payloads:
        prices=raw["prices_by_id"][p["stock_id"]]
        if prices!=p.get("prices"):raise ValueError("daily_capture_sequence_payload_changed")
        rows=prices[-target_points:]
        symbol_nulls=sum(1 for r in rows if _is_adj_open_null(r))
        if symbol_nulls:
            adj_open_null_count+=symbol_nulls
            adj_open_null_symbols.append(p["symbol"])
        out.append({"symbol":p["symbol"],"dates":[r["date"] for r in rows],"prices":[r["adj_close"] for r in rows],
            "price_basis":"finlab_adjusted_close","sequence_source":"finlab_single_capture",
            "history_points_available":len(prices),"status":"ready" if rows else "unavailable",
            "reason":None if rows else "payload_market_dates_missing"})
    if adj_open_null_count>0:
        logger.warning(
            "[daily_capture_sources] serving sequence adj_open null detected: "
            "decision_date=%s capture_id=%s adj_open_null_count=%d affected_symbols=%d sample=%s",
            decision_date,binding["price_capture"]["capture_id"],
            adj_open_null_count,len(adj_open_null_symbols),
            ",".join(str(s) for s in adj_open_null_symbols[:10]),
        )
    return out,{"schema_version":"state-space-single-capture-v1","source":"finlab_single_capture",
        "decision_date":decision_date,"target_points":target_points,"input_series":len(payloads),"output_series":len(out),
        "capture_id":binding["price_capture"]["capture_id"],"feature_source_digest":binding["feature_source_digest"],
        "source_packet_checksum":packet["source_checksum"],"knowledge_scope":"observed_at_capture_not_historical_asof",
        "adj_open_null_count":adj_open_null_count,"adj_open_null_symbol_count":len(adj_open_null_symbols),
        "adj_open_null_symbols_sample":adj_open_null_symbols[:10]}


# Card #956 (P3 ops 956-b4): Additive PG-native SQL constants (D1 runtime untouched).
# PK `id` makes `ORDER BY id DESC LIMIT 20` uniquely deterministic without additional tie-breakers.
PG_DAILY_CAPTURE_SOURCES_SQL = {
    "fetch_ops_chip_reconcile_rows": {
        "statement_key": "ops:read:e457524874c4d133",
        "pg_sql": (
            "SELECT date, status, evidence "
            "FROM ops.observability_events "
            "WHERE domain = $1 AND date = $2 "
            "ORDER BY id DESC "
            "LIMIT 20"
        ),
    },
}
