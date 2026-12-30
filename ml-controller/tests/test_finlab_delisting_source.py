"""Unit tests for FinLab delisting source and SPEC §B.1/§B.2 exclusion classifier."""
from __future__ import annotations

from datetime import datetime, timezone
import sys
from pathlib import Path

import pandas as pd
import pytest

ML_CONTROLLER_ROOT = Path(__file__).resolve().parents[1]
if str(ML_CONTROLLER_ROOT) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_ROOT))

from services.finlab_delisting_source import (  # noqa: E402
    DELISTING_REVOKE_AMBIGUOUS_REASON,
    DelistingSourceError,
    classify_delisting_announcement,
    fetch_finlab_delisting_announcements,
    normalize_delisting_frames,
)


def test_classifier_confirms_true_twse_and_tpex_delistings():
    cases = [
        ("2314", "sii", "2026-11-10", "2026-12-21",
         "台揚科技股份有限公司（公司代號：2314）上市有價證券終止上市日期。"),
        ("1589", "sii", "2026-10-08", "2026-11-18",
         "永冠能源科技集團有限公司（代號：1589）上市有價證券終止上市暨停止公開發行日期。"),
        ("8183", "otc", "2026-09-03", "2026-10-01",
         "公告台灣精星科技股份有限公司上櫃之有價證券(股票代號：8183，以下簡稱精星公司)自115年9月23日起停止櫃檯買賣，並自115年10月1日..."),
        ("3426", "otc", "2026-04-23", "2026-06-08",
         "公告台興電子股份有限公司上櫃之有價證券（股票代號：3426，以下簡稱台興公司）自115年6月2日起停止櫃檯買賣，並自115年6月8日起終止櫃..."),
        ("6806", "sii", "2026-05-13", "2026-06-23",
         "森崴能源股份有限公司（公司代號：6806）上市有價證券繼續列為變更交易辦法並加採行分盤集合競價方式暨終止上市。"),
        ("3454", "sii", "2026-02-23", "2026-03-27",
         "晶睿通訊股份有限公司（公司代號：3454）上市有價證券因終止上市而暫停融資融券交易。"),
        ("2823", "sii", "2021-12-01", "2021-12-30",
         "中國人壽保險股份有限公司（公司代號：2823）因與中華開發金融控股股份有限公司（公司代號：2883）進行股份轉換，停止其股東名簿記載之變更及其上市有價證券停止買賣暨終止上市日期。"),
    ]
    for sym, mkt, ann, term, subj in cases:
        res = classify_delisting_announcement(
            symbol=sym, market=mkt, announcement_date=ann, termination_date=term, subject=subj
        )
        assert res.classification == "confirmed_delisting", f"{sym} failed: {res}"
        assert res.announcement_date == ann
        assert res.termination_date == term


def test_classifier_excludes_otc_to_twse_and_twse_to_otc_transfers():
    # Subject-based transfer exclusions
    transfer_subjects = [
        ("6488", "otc", "公告某公司（股票代號：6488）因上櫃轉上市，自115年12月1日起終止櫃檯買賣。"),
        ("1256", "otc", "公告鮮活控股（代號：1256）因於臺灣證券交易所上市而申請終止櫃檯買賣。"),
        ("6947", "otc", "台鎔科技材料股份有限公司因於臺灣證券交易所創新板上市而申請終止興櫃股票櫃檯買賣。"),
        ("3001", "sii", "公告某公司（公司代號：3001）因上市轉上櫃，自115年11月1日起終止上市。"),
        ("6799", "sii", "公告某公司（公司代號：6799）創新板轉列一般板上市買賣。"),
    ]
    for sym, mkt, subj in transfer_subjects:
        res = classify_delisting_announcement(
            symbol=sym,
            market=mkt,
            announcement_date="2026-11-01",
            termination_date="2026-12-01",
            subject=subj,
        )
        assert res.classification == "excluded_transfer", f"{sym} should be excluded_transfer, got {res}"

    # Registry-based OTC->TWSE cross-check even when subject omits the word "轉上市"
    res_reg = classify_delisting_announcement(
        symbol="6488",
        market="otc",
        announcement_date="2026-11-10",
        termination_date="2026-12-01",
        subject="公告環球晶圓（股票代號：6488）自115年12月1日起終止櫃檯買賣。",
        otc_transfer_dates={"6488": ["2026-12-01"]},
    )
    assert res_reg.classification == "excluded_transfer"
    assert res_reg.classification_reason == "otc_to_twse_transfer_registry"


def test_classifier_excludes_renames_and_holding_company_ticker_changes():
    cases = [
        ("5371", "otc",
         "公告中光電投資控股股份有限公司(證券代號：3718)普通股股票於115年9月3日開始在證券商營業處所買賣並自同日起得為融資融券交易，暨中強光電股份有限公司(證券代號：5371)有價證券自同日起終止在證券商營業處所買賣。"),
        ("6288", "sii",
         "聯嘉光電股份有限公司（公司代號：6288）因依據企業併購法規定轉換為聯嘉光電投資控股股份有限公司（公司代號：3717），停止其股東名簿記載之變更及其上市有價證券停止買賣暨終止上市日期。"),
        ("2330", "sii",
         "公告某公司（公司代號：2330）更名換發新股票上市買賣，舊股票終止上市。"),
        ("2454", "sii",
         "公告某公司（公司代號：2454）因改名變更公司名稱並換代號為9999，原股票終止上市。"),
    ]
    for sym, mkt, subj in cases:
        res = classify_delisting_announcement(
            symbol=sym,
            market=mkt,
            announcement_date="2026-08-01",
            termination_date="2026-09-03",
            subject=subj,
        )
        assert res.classification == "excluded_rename_or_ticker_change", f"{sym}: {res}"


def test_classifier_marks_ambiguous_and_omnibus_non_delisting_clauses_notify_only():
    # Real FinLab 2019-05-02 omnibus notice: 910482 only changed trading method while 910708 delisted!
    omnibus = (
        "聖馬丁國際控股有限公司參與發行之臺灣存託憑證（證券代號：910482）併案繼續列為變更交易方法有價證券、"
        "恒大健康產業集團有限公司參與發行之臺灣存託憑證（證券代號：910708）併案繼續列為變更交易方法有價證券並自108年6月10日終止上市、"
        "暨神州數碼控股有限公司參與發行之臺灣存託憑證(證券代號：910861)恢復普通交易方法事宜。"
    )
    r_910482 = classify_delisting_announcement(
        symbol="910482", market="sii", announcement_date="2019-05-02", termination_date="2019-06-10", subject=omnibus
    )
    assert r_910482.classification == "ambiguous_notify_only"
    assert r_910482.classification_reason == "omnibus_notice_symbol_clause_not_delisting"

    r_910708 = classify_delisting_announcement(
        symbol="910708", market="sii", announcement_date="2019-05-02", termination_date="2019-06-10", subject=omnibus
    )
    assert r_910708.classification == "confirmed_delisting"

    # Missing subject / inverted dates / non-delisting subject
    r_empty = classify_delisting_announcement(
        symbol="2314", market="sii", announcement_date="2026-11-10", termination_date="2026-12-21", subject=""
    )
    assert r_empty.classification == "ambiguous_notify_only"

    r_inverted = classify_delisting_announcement(
        symbol="2314", market="sii", announcement_date="2026-12-21", termination_date="2026-11-10",
        subject="台揚科技（2314）終止上市日期。",
    )
    assert r_inverted.classification == "ambiguous_notify_only"

    r_vague = classify_delisting_announcement(
        symbol="2314", market="sii", announcement_date="2026-11-10", termination_date="2026-12-21",
        subject="台揚科技（2314）重大訊息公告。",
    )
    assert r_vague.classification == "ambiguous_notify_only"


def test_normalize_and_fetch_fail_closed_on_source_error():
    df_ann = pd.DataFrame([
        {
            "symbol": "2314", "stock_id": "2314", "市場別": "sii",
            "公告日期": pd.Timestamp("2026-11-10"), "終止日期": pd.Timestamp("2026-12-21"),
            "主旨": "台揚科技股份有限公司（公司代號：2314）上市有價證券終止上市日期。",
        },
        {
            "symbol": "6488", "stock_id": "6488", "市場別": "otc",
            "公告日期": pd.Timestamp("2026-11-12"), "終止日期": pd.Timestamp("2026-12-01"),
            "主旨": "公告環球晶圓（6488）自115年12月1日起終止櫃檯買賣。",
        },
    ])
    df_otc = pd.DataFrame([
        {"stock_id": "6488", "終止上櫃日期": pd.Timestamp("2026-12-01"), "下櫃轉上市": "Y"},
    ])
    payload = normalize_delisting_frames(
        df_ann,
        otc_delisted_frame=df_otc,
        observed_at=datetime(2026, 12, 28, 0, 0, tzinfo=timezone.utc),
    )
    assert payload["counts"]["confirmed_delisting"] == 1
    assert payload["counts"]["excluded_transfer"] == 1
    assert payload["otc_transfer_cross_check"] is True

    # Primary source failure MUST raise DelistingSourceError (never silently return empty)
    def broken_getter(name: str):
        raise RuntimeError("finlab_network_down")

    with pytest.raises(DelistingSourceError, match="finlab_delisting_fetch_failed"):
        fetch_finlab_delisting_announcements(getter=broken_getter)

    # Missing required columns MUST raise DelistingSourceError
    with pytest.raises(DelistingSourceError, match="finlab_delisting_schema_missing"):
        normalize_delisting_frames(pd.DataFrame([{"symbol": "2314"}]))


def test_b7_simulation_counts_and_days_only_catches_delistings_and_never_sells_transfers():
    repo_root = ML_CONTROLLER_ROOT.parent
    if str(repo_root / "scripts") not in sys.path:
        sys.path.insert(0, str(repo_root / "scripts"))
    from verify_delisting_10y_simulation import simulate_10y_delisting_counts

    dates = pd.bdate_range("2026-10-01", "2026-12-24")
    close_df = pd.DataFrame(index=dates)
    # 2314: true delisting, trades until 2026-11-25 after 2026-11-10 announcement
    close_df["2314"] = [20.0 if d <= pd.Timestamp("2026-11-25") else float("nan") for d in dates]
    # 1589: already halted before 2026-10-08 announcement
    close_df["1589"] = [10.0 if d <= pd.Timestamp("2026-10-05") else float("nan") for d in dates]
    # 5371: holding-company ticker change (excluded from auto-sell)
    close_df["5371"] = [80.0 if d <= pd.Timestamp("2026-11-05") else float("nan") for d in dates]
    # 6488: OTC -> TWSE transfer, still trading through 2026-12-24
    close_df["6488"] = [350.0 for _ in dates]

    delisting_ann_df = pd.DataFrame([
        {
            "stock_id": "2314", "市場別": "sii",
            "公告日期": pd.Timestamp("2026-11-10"), "終止日期": pd.Timestamp("2026-12-01"),
            "主旨": "台揚科技股份有限公司（公司代號：2314）上市有價證券終止上市日期。",
        },
        {
            "stock_id": "1589", "市場別": "sii",
            "公告日期": pd.Timestamp("2026-10-08"), "終止日期": pd.Timestamp("2026-11-18"),
            "主旨": "永冠能源科技集團有限公司（代號：1589）上市有價證券終止上市暨停止公開發行日期。",
        },
        {
            "stock_id": "5371", "市場別": "otc",
            "公告日期": pd.Timestamp("2026-10-28"), "終止日期": pd.Timestamp("2026-11-06"),
            "主旨": "公告中光電投資控股股份有限公司(證券代號：3718)普通股股票於115年11月6日開始在證券商營業處所買賣，暨中強光電股份有限公司(證券代號：5371)有價證券自同日起終止在證券商營業處所買賣。",
        },
    ])
    otc_delisted_df = pd.DataFrame([
        {"stock_id": "6488", "終止上櫃日期": pd.Timestamp("2026-11-01"), "下櫃轉上市": "Y"},
    ])

    report = simulate_10y_delisting_counts(
        close_df=close_df,
        delisting_ann_df=delisting_ann_df,
        otc_delisted_df=otc_delisted_df,
        start_date="2026-01-01",
    )
    ended = report["ended_4digit_common_stocks"]
    assert ended["caught_confirmed_delistings"] == 2
    assert ended["caught_sellable_after_announcement"] == 1
    assert ended["caught_already_halted_at_announcement"] == 1
    assert ended["excluded_holding_co_ticker_changes"] == 1
    assert ended["trading_days_to_first_sell_after_announcement"]["immediate_next_session_count"] == 1

    transfers = report["otc_to_twse_transfers_verification"]
    assert transfers["total_transfers_since_start"] == 1
    assert transfers["still_trading_at_market_last_date"] == 1
    assert transfers["false_auto_sell_real_feed"] == 0
    assert transfers["false_auto_sell_adversarial_subject"] == 0
    assert transfers["false_auto_sell_adversarial_registry"] == 0



def _otc_notice(subject: str) -> pd.DataFrame:
    return pd.DataFrame([{
        "stock_id": "9999", "市場別": "otc", "公告日期": pd.Timestamp("2026-11-10"),
        "終止日期": pd.Timestamp("2026-12-01"), "主旨": subject,
    }])


def test_empty_source_is_an_error_not_zero_delistings():
    frame = _otc_notice("公告某公司（股票代號：9999）自115年12月1日起終止櫃檯買賣。")
    with pytest.raises(DelistingSourceError, match="finlab_delisting_announcements_empty"):
        normalize_delisting_frames(frame.iloc[0:0])
    with pytest.raises(DelistingSourceError, match="finlab_delisting_announcements_empty"):
        normalize_delisting_frames(frame.assign(公告日期=None))


def test_otc_delisting_is_notify_only_while_the_transfer_registry_is_unavailable():
    frame = _otc_notice("公告某公司（股票代號：9999）自115年12月1日起終止櫃檯買賣。")

    def getter(name: str):
        if name == "delisting_announcements":
            return frame
        raise RuntimeError("registry_down")

    row = fetch_finlab_delisting_announcements(getter=getter)["announcements"][0]
    assert (row["classification"], row["classification_reason"]) == ("ambiguous_notify_only", "otc_transfer_registry_unavailable")
    registry = pd.DataFrame([{"stock_id": "8888", "終止上櫃日期": pd.Timestamp("2020-01-02"), "下櫃轉上市": "Y"}])
    row = normalize_delisting_frames(frame, otc_delisted_frame=registry)["announcements"][0]
    assert row["classification"] == "confirmed_delisting"


@pytest.mark.parametrize("subject", [
    "公告某公司（股票代號：9999）股票將於臺灣證券交易所上市買賣，自115年12月1日起終止櫃檯買賣。",
    "公告某公司（股票代號：9999）因申請股票上市，自115年12月1日起終止上櫃。",
])
def test_otc_subject_mentioning_a_listing_in_unknown_words_is_notify_only(subject):
    res = classify_delisting_announcement(
        symbol="9999", market="otc", announcement_date="2026-11-10", termination_date="2026-12-01", subject=subject)
    assert res.classification == "ambiguous_notify_only"


def test_b7_simulation_reports_a_still_trading_stock_classified_as_delisting():
    sys.path.insert(0, str(ML_CONTROLLER_ROOT.parent / "scripts"))
    from verify_delisting_10y_simulation import simulate_10y_delisting_counts

    dates = pd.bdate_range("2026-10-01", "2026-12-24")
    report = simulate_10y_delisting_counts(
        close_df=pd.DataFrame({"9999": [1.0] * len(dates)}, index=dates),
        delisting_ann_df=_otc_notice("公告某公司（股票代號：9999）自115年11月1日起終止櫃檯買賣。"),
        otc_delisted_df=pd.DataFrame([{"stock_id": "9999", "終止上櫃日期": pd.Timestamp("2025-01-02"), "下櫃轉上市": "Y"}]),
        start_date="2025-01-01",
    )
    transfers = report["otc_to_twse_transfers_verification"]
    assert transfers["false_auto_sell_real_feed"] == 1
    assert report["still_trading_confirmed_symbols"] == ["9999"]


@pytest.mark.parametrize("subject, expected_classification, expected_reason", [
    # Exact shared sentence list mirrored verbatim in worker/src/lib/delistingEvents.test.ts.
    # Case 2: delisting wording without any revoke word -> confirmed_delisting
    ("某公司（公司代號：9999）經停止買賣，終止上市有價證券。", "confirmed_delisting", "confirmed_delisting_subject"),
    ("某某（公司代號：9999）終止上市暨停止公開發行日期。", "confirmed_delisting", "confirmed_delisting_subject"),
    ("某某（公司代號：9999）上櫃有價證券終止櫃檯買賣暨停止公開發行日期。", "confirmed_delisting", "confirmed_delisting_subject"),
    # Case 1: delisting wording + any revoke word -> subject_delisting_revoke_ambiguous (r3 / former Stage 2)
    ("某公司（公司代號：9999）撤銷原公告終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("某公司（公司代號：9999）暫緩終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告撤銷某某股份有限公司（公司代號：9999）普通股終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("撤銷本公司115年11月1日公告之某某（公司代號：9999）終止上市案。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("某某（公司代號：9999）終止上市乙案，業經撤銷。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    # Former Rule 4 allowlist sentences (deleted per SA 12/29) -> Case 1
    ("某公司（公司代號：9999）撤銷公開發行並終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("某某（公司代號：9999）撤銷公開發行並終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("某某（公司代號：9999）經主管機關撤銷公司登記，終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("某某（公司代號：9999）終止上市暨公開發行一併撤銷。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    # CR r4 5 sentences -> Case 1
    ("取消融資融券交易暨終止上市", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("經法院撤銷重整裁定終止上市", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）終止上市案，經股東臨時會決議取消。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）撤銷股東會決議之終止上市案。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）終止上市案，因重整裁定確定而撤銷。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    # self-996-fix.patch 9 sentences -> ALL Case 1 under SA 12/29 2-case rule
    ("公告某某（公司代號：9999）取消融資融券交易暨終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某甲（公司代號：8888）撤銷變更交易方法、某某（公司代號：9999）終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）終止上市、某甲（公司代號：8888）處置措施取消。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）經法院撤銷重整裁定終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）終止上市，原訂股東臨時會取消。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）撤回終止上市申請。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）申請終止上市案，業經撤回。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）終止上市處分撤銷確定。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）廢止終止上市公告。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    # CR r5 reviewer adversarial sentences -> ALL Case 1
    ("公告取消融資融券交易之某某（公司代號：9999）普通股終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告經法院撤銷重整裁定之某某（公司代號：9999）普通股終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告取消現金增資某某（公司代號：9999）普通股終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告不予暫緩終止上市，某某（公司代號：9999）自115年12月21日起終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("某某（公司代號：9999）申請撤銷終止上市處分，業經駁回，仍自115年12月21日起終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("某某（公司代號：9999）不得撤回終止上市申請。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告撤銷某甲（公司代號：8888）終止上市，某某（公司代號：9999）終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("某某（公司代號：9999）原核准終止上市暨公開發行一併撤銷，繼續上市買賣。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("某某（公司代號：9999）撤銷公開發行並終止上市案，業經股東會否決。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）終止上市公告取消後重行審核。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    # Isolated 1-per-word mutation coverage for all 12 revoke words
    ("公告某某（公司代號：9999）終止上市並撤銷相關登記。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）終止上市案因故撤回部分文件。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）經廢止營業許可並終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）終止上市，同步取消信用交易資格。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）終止上市作業暫緩辦理。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）終止上市處分經法院裁定停止執行。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）股票註銷並終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）原終止上市通知作廢。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）免予終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）不予終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）終止上市日期延後。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）終止上市申請經主管機關駁回。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    # Whitespace & fullwidth-space stripping inside revoke words
    ("公告某某（公司代號：9999）撤 銷原公告終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）撤\u3000銷原公告終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）停 止\u3000執 行終止上市處分。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
    ("公告某某（公司代號：9999）不\u3000予終止上市。", "ambiguous_notify_only", DELISTING_REVOKE_AMBIGUOUS_REASON),
])
def test_a_withdrawn_delisting_is_not_a_delisting(subject, expected_classification, expected_reason):
    for market in ("sii", "otc"):
        res = classify_delisting_announcement(
            symbol="9999", market=market, announcement_date="2026-11-10", termination_date="2026-12-21", subject=subject
        )
        assert res.classification == expected_classification, f"{market}: {subject}"
        assert res.classification_reason == expected_reason, f"{market}: {subject}"


def test_normalize_dedup_key_preserves_distinct_classification_reasons_same_day():
    df_ann = pd.DataFrame([
        {
            "stock_id": "9999", "市場別": "sii",
            "公告日期": pd.Timestamp("2026-11-10"), "終止日期": pd.Timestamp("2026-12-21"),
            "主旨": "某某（公司代號：9999）重大訊息公告。",
        },
        {
            "stock_id": "9999", "市場別": "sii",
            "公告日期": pd.Timestamp("2026-11-10"), "終止日期": pd.Timestamp("2026-12-21"),
            "主旨": "某某（公司代號：9999）撤銷原公告終止上市。",
        },
    ])
    payload = normalize_delisting_frames(
        df_ann,
        observed_at=datetime(2026, 12, 30, 0, 0, tzinfo=timezone.utc),
    )
    reasons = {row["classification_reason"] for row in payload["announcements"]}
    assert reasons == {"subject_missing_delisting_phrase", DELISTING_REVOKE_AMBIGUOUS_REASON}


@pytest.mark.parametrize(
    "subject,term_date,expected_term",
    [
        ("公告撤銷台揚（公司代號：2314）終止上市。", "2026-12-21", "2026-12-21"),
        ("公告撤銷台揚（公司代號：2314）終止上市。", None, None),
        ("公告撤銷台揚（公司代號：2314）終止上市。", "2026-11-08", None),
        ("公告撤銷台揚（公司代號：2314）更名暨終止上市。", "2026-12-21", "2026-12-21"),
        ("公告撤銷台揚（公司代號：2314）上市轉上櫃及終止上市案。", "2026-12-21", "2026-12-21"),
    ],
)
def test_cr_r6_revoke_wins_over_missing_date_rename_and_transfer(subject, term_date, expected_term):
    for market in ("sii", "otc"):
        res = classify_delisting_announcement(
            symbol="2314",
            market=market,
            announcement_date="2026-11-10",
            termination_date=term_date,
            subject=subject,
        )
        assert res.classification == "ambiguous_notify_only", f"{market}: {subject}"
        assert res.classification_reason == DELISTING_REVOKE_AMBIGUOUS_REASON, f"{market}: {subject}"
        assert res.termination_date == expected_term, f"{market}: {subject}"


def test_cr_r6_revoke_keeps_otc_registry_and_omnibus_exceptions():
    otc_transfer = classify_delisting_announcement(
        symbol="6488",
        market="otc",
        announcement_date="2026-11-10",
        termination_date="2026-12-21",
        subject="公告撤銷環球晶圓（股票代號：6488）原終止櫃檯買賣作業。",
        otc_transfer_dates={"6488": ["2026-12-21"]},
    )
    assert otc_transfer.classification == "excluded_transfer"
    assert otc_transfer.classification_reason == "otc_to_twse_transfer_registry"

    omnibus = classify_delisting_announcement(
        symbol="2314",
        market="sii",
        announcement_date="2026-11-10",
        termination_date="2026-12-21",
        subject="公告甲公司（公司代號：2314）變更交易方法；另撤銷乙公司（公司代號：5678）終止上市。",
    )
    assert omnibus.classification == "ambiguous_notify_only"
    assert omnibus.classification_reason == "omnibus_notice_symbol_clause_not_delisting"
