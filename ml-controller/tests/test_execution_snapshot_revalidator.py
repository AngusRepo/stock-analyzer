from pathlib import Path
import sys
from datetime import datetime, timedelta, timezone


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.execution_snapshot_revalidator import revalidate_authoritative_snapshots  # noqa: E402


# Fixed intraday timestamp: 2026-12-21 10:15:30.000+08:00 (02:15:30.000Z)
NOW = datetime(2026, 12, 21, 2, 15, 30, tzinfo=timezone.utc)
UNSET = object()


class Response:
    status_code = 200

    def __init__(
        self,
        lot_type: str,
        *,
        age_ms: int | float | None = 100,
        bid: float = 142.5,
        ask: float = 143.0,
        source_age_ms: int = 0,
        confirmation_mode: str | None = None,
        confirmed_age_ms: int = 0,
        received_age_ms: int = 0,
        stream_heartbeat_age_ms: object = UNSET,
        static_source_max_age_ms: object = UNSET,
        session_epoch: int = 7,
        now: datetime = NOW,
    ) -> None:
        self.lot_type = lot_type
        self.age_ms = age_ms
        self.bid = bid
        self.ask = ask
        self.source_age_ms = source_age_ms
        self.confirmation_mode = confirmation_mode
        self.confirmed_age_ms = confirmed_age_ms
        self.received_age_ms = received_age_ms
        self.stream_heartbeat_age_ms = stream_heartbeat_age_ms
        self.static_source_max_age_ms = static_source_max_age_ms
        self.session_epoch = session_epoch
        self.now = now

    def json(self):
        obs = {
            "lot_type": self.lot_type,
            "quote_age_ms": self.age_ms,
            "bid_prices": [self.bid],
            "ask_prices": [self.ask],
            "bid_volumes": [10],
            "ask_volumes": [10],
            "source_time": (self.now - timedelta(milliseconds=self.source_age_ms)).isoformat(),
            "received_at": (self.now - timedelta(milliseconds=self.received_age_ms)).isoformat(),
            "confirmed_at": (self.now - timedelta(milliseconds=self.confirmed_age_ms)).isoformat(),
            "confirmation_mode": self.confirmation_mode,
            "session_epoch": self.session_epoch,
        }
        if self.stream_heartbeat_age_ms is not UNSET:
            obs["stream_heartbeat_age_ms"] = self.stream_heartbeat_age_ms
        if self.static_source_max_age_ms is not UNSET:
            obs["static_source_max_age_ms"] = self.static_source_max_age_ms
        return {
            "status": "ok",
            "data": {"4953": obs},
        }


def _packet(
    side: str = "sell",
    *,
    symbol: str = "4953",
    limit_price: float | None = None,
    legs: list[dict] | None = None,
    quote_max_age: dict | None = None,
    include_quote_max_age: bool = True,
    snapshot_max_age_ms: int | None = None,
    session_epoch: int | None = None,
) -> dict:
    resolved_legs = legs or [
        {"lotType": "board_lot", "shares": 1000},
        {"lotType": "odd_lot", "shares": 200},
    ]
    resolved_price = limit_price if limit_price is not None else (142 if side == "sell" else 143)
    packet: dict = {
        "intent": {
            "symbol": symbol,
            "side": side,
            "limitPrice": resolved_price,
            "requestedShares": sum(leg["shares"] for leg in resolved_legs),
            "orderLegs": resolved_legs,
        }
    }
    if include_quote_max_age:
        packet["execution_quote_max_age_ms"] = quote_max_age or {
            "book": 1500,
            "l5_board": 3000,
            "l5_odd_lot": 10_000,
        }
    if snapshot_max_age_ms is not None or session_epoch is not None:
        packet["execution_snapshots"] = {}
        for leg in resolved_legs:
            snap: dict = {"lot_type": leg["lotType"]}
            if snapshot_max_age_ms is not None:
                snap["max_age_ms"] = snapshot_max_age_ms
            if session_epoch is not None:
                snap["session_epoch"] = session_epoch
            packet["execution_snapshots"][leg["lotType"]] = snap
    return packet


def _env(*, legacy_max_age: str | None = None) -> dict[str, str]:
    env = {
        "SHIOAJI_PROXY_URL": "https://hub.invalid",
        "PROXY_SERVICE_TOKEN": "test-token",
    }
    if legacy_max_age is not None:
        env["LIVE_EXECUTION_MAX_SNAPSHOT_AGE_MS"] = legacy_max_age
    return env


def test_revalidation_requires_fresh_marketability_for_each_lot() -> None:
    calls: list[str] = []

    def post(url, headers, json, timeout):
        calls.append(json["lot_type"])
        return Response(json["lot_type"])

    result = revalidate_authoritative_snapshots(_packet(), env=_env(), post_fn=post, now=NOW)
    assert result["errors"] == []
    assert calls == ["board_lot", "odd_lot"]


def test_stale_odd_lot_book_blocks_entire_intent() -> None:
    def post(url, headers, json, timeout):
        age = 1600 if json["lot_type"] == "odd_lot" else 100
        return Response(json["lot_type"], age_ms=age)

    result = revalidate_authoritative_snapshots(_packet(), env=_env(), post_fn=post, now=NOW)
    assert result["errors"] == ["authoritative_hub_book_stale:odd_lot"]


def test_wrong_lot_book_blocks_submit() -> None:
    def post(url, headers, json, timeout):
        return Response("board_lot")

    result = revalidate_authoritative_snapshots(_packet("buy"), env=_env(), post_fn=post, now=NOW)
    assert "authoritative_hub_lot_type_mismatch:odd_lot" in result["errors"]


def test_buy_ask_above_limit_blocks_submit() -> None:
    def post(url, headers, json, timeout):
        return Response(json["lot_type"], bid=143, ask=143.5)

    result = revalidate_authoritative_snapshots(_packet("buy"), env=_env(), post_fn=post, now=NOW)
    assert "authoritative_hub_ask_above_limit:board_lot" in result["errors"]
    assert "authoritative_hub_ask_above_limit:odd_lot" in result["errors"]


def test_static_odd_lot_confirmation_allows_unchanged_same_session_book_with_healthy_heartbeat() -> None:
    for mode, source_age_ms, heartbeat in (
        ("quote_session_static_book", 26_000, 200),
        ("quote_session_static_book", 176_000, 10_000),
        ("symbol_event", 7_700, UNSET),
    ):
        def post(url, headers, json, timeout):
            is_odd = json["lot_type"] == "odd_lot"
            return Response(
                json["lot_type"],
                source_age_ms=source_age_ms if is_odd else 0,
                confirmation_mode=mode if is_odd else None,
                stream_heartbeat_age_ms=heartbeat if is_odd else UNSET,
            )

        for side in ("buy", "sell"):
            result = revalidate_authoritative_snapshots(_packet(side), env=_env(), post_fn=post, now=NOW)
            assert result["errors"] == [], (mode, source_age_ms, side, result["errors"])


def test_static_book_requires_healthy_stream_heartbeat_and_blocks_missing_invalid_or_stale() -> None:
    for heartbeat, expected in (
        (UNSET, "authoritative_hub_stream_heartbeat_missing:odd_lot"),
        (None, "authoritative_hub_stream_heartbeat_missing:odd_lot"),
        (True, "authoritative_hub_stream_heartbeat_invalid:odd_lot"),
        (-1, "authoritative_hub_stream_heartbeat_invalid:odd_lot"),
        (float("nan"), "authoritative_hub_stream_heartbeat_invalid:odd_lot"),
        (10_001, "authoritative_hub_stream_heartbeat_stale:odd_lot"),
    ):
        def post(url, headers, json, timeout):
            is_odd = json["lot_type"] == "odd_lot"
            return Response(
                json["lot_type"],
                source_age_ms=25_000 if is_odd else 0,
                confirmation_mode="quote_session_static_book" if is_odd else None,
                stream_heartbeat_age_ms=heartbeat if is_odd else UNSET,
            )

        result = revalidate_authoritative_snapshots(_packet("buy"), env=_env(), post_fn=post, now=NOW)
        assert expected in result["errors"], (heartbeat, result["errors"])


def test_symbol_event_and_static_book_still_block_future_time_stale_confirmation_and_epoch_change() -> None:
    cases = [
        # symbol_event respects signed l5_odd_lot (10_000 ms)
        (
            "symbol_event",
            10_001,
            0,
            200,
            7,
            "authoritative_hub_source_time_stale:odd_lot",
        ),
        # future source_time still blocked on static book
        (
            "quote_session_static_book",
            -100,
            0,
            200,
            7,
            "authoritative_hub_source_time_stale:odd_lot",
        ),
        # stale confirmed_at (> 1500ms) still blocked on static book
        (
            "quote_session_static_book",
            25_000,
            1_501,
            200,
            7,
            "authoritative_hub_confirmation_stale:odd_lot",
        ),
        # session_epoch change still blocked on static book
        (
            "quote_session_static_book",
            25_000,
            0,
            200,
            8,
            "authoritative_hub_session_epoch_changed:odd_lot",
        ),
    ]
    for mode, source_age_ms, confirmed_age_ms, heartbeat, epoch, expected in cases:
        def post(url, headers, json, timeout):
            is_odd = json["lot_type"] == "odd_lot"
            return Response(
                json["lot_type"],
                source_age_ms=source_age_ms if is_odd else 0,
                confirmed_age_ms=confirmed_age_ms if is_odd else 0,
                confirmation_mode=mode if is_odd else None,
                stream_heartbeat_age_ms=heartbeat if is_odd else UNSET,
                session_epoch=epoch if is_odd else 7,
            )

        result = revalidate_authoritative_snapshots(
            _packet("buy", session_epoch=7), env=_env(), post_fn=post, now=NOW
        )
        assert expected in result["errors"], (mode, expected, result["errors"])


def test_pre_prb_packet_accepts_signed_snapshot_max_age_even_when_env_still_500() -> None:
    def post(url, headers, json, timeout):
        is_odd = json["lot_type"] == "odd_lot"
        return Response(
            json["lot_type"],
            age_ms=900,
            source_age_ms=25_000 if is_odd else 900,
            confirmed_age_ms=900,
            received_age_ms=900,
            confirmation_mode="quote_session_static_book" if is_odd else None,
            stream_heartbeat_age_ms=200 if is_odd else UNSET,
        )

    packet = _packet("buy", include_quote_max_age=False, snapshot_max_age_ms=1500)
    result = revalidate_authoritative_snapshots(packet, env=_env(legacy_max_age="500"), post_fn=post, now=NOW)
    assert result["errors"] == []


def test_pre_prb_packet_symbol_event_uses_proxy_bounded_source_cap_and_fails_closed_if_missing() -> None:
    packet = _packet("buy", include_quote_max_age=False, snapshot_max_age_ms=1500)

    def post_with_proxy_limit(url, headers, json, timeout):
        is_odd = json["lot_type"] == "odd_lot"
        return Response(
            json["lot_type"],
            source_age_ms=7_700 if is_odd else 0,
            confirmation_mode="symbol_event" if is_odd else None,
            static_source_max_age_ms=10_000 if is_odd else 3_000,
        )

    ok = revalidate_authoritative_snapshots(packet, env=_env(), post_fn=post_with_proxy_limit, now=NOW)
    assert ok["errors"] == []

    def post_without_proxy_limit(url, headers, json, timeout):
        is_odd = json["lot_type"] == "odd_lot"
        return Response(
            json["lot_type"],
            source_age_ms=7_700 if is_odd else 0,
            confirmation_mode="symbol_event" if is_odd else None,
        )

    blocked = revalidate_authoritative_snapshots(packet, env=_env(), post_fn=post_without_proxy_limit, now=NOW)
    assert "authoritative_hub_source_max_age_unavailable:odd_lot" in blocked["errors"]


def test_missing_all_max_age_sources_fails_closed_with_no_default() -> None:
    called = False

    def post(url, headers, json, timeout):
        nonlocal called
        called = True
        return Response(json["lot_type"])

    packet = _packet("buy", include_quote_max_age=False)
    result = revalidate_authoritative_snapshots(packet, env=_env(), post_fn=post, now=NOW)
    assert result["errors"] == ["execution_quote_max_age_unavailable"]
    assert called is False


def test_signed_quote_max_age_overrides_proxy_limit_and_enforces_hard_cap() -> None:
    # Signed KV l5_odd_lot=5000 blocks a 7000ms odd-lot symbol_event even if proxy reports 10000.
    def post(url, headers, json, timeout):
        is_odd = json["lot_type"] == "odd_lot"
        return Response(
            json["lot_type"],
            source_age_ms=7_000 if is_odd else 0,
            confirmation_mode="symbol_event" if is_odd else None,
            static_source_max_age_ms=10_000 if is_odd else 3_000,
        )

    packet = _packet("buy", quote_max_age={"book": 1500, "l5_board": 3000, "l5_odd_lot": 5000})
    result = revalidate_authoritative_snapshots(packet, env=_env(), post_fn=post, now=NOW)
    assert "authoritative_hub_source_time_stale:odd_lot" in result["errors"]

    # Out-of-bounds signed book (> hard cap 10_000) fails closed before any hub call.
    bad_packet = _packet("buy", quote_max_age={"book": 10_001, "l5_board": 12_000, "l5_odd_lot": 20_000})
    bad_result = revalidate_authoritative_snapshots(bad_packet, env=_env(), post_fn=post, now=NOW)
    assert bad_result["errors"] == ["execution_quote_max_age_invalid"]


def test_revalidation_invalid_explicit_max_snapshot_age_fails_closed() -> None:
    calls: list[str] = []

    def post(url, headers, json, timeout):
        calls.append(json["lot_type"])
        return Response(json["lot_type"])

    for limit in (0, -1, True, 500.0, "500"):
        result = revalidate_authoritative_snapshots(
            _packet(), env=_env(), post_fn=post, max_snapshot_age_ms=limit, now=NOW  # type: ignore[arg-type]
        )
        assert result["errors"] == ["authoritative_hub_snapshot_age_limit_unavailable"]
    assert calls == []


def test_explicit_max_snapshot_age_tightens_and_works_for_headerless_probe() -> None:
    def post(url, headers, json, timeout):
        return Response(json["lot_type"], age_ms=300, source_age_ms=0, received_age_ms=0)

    # Tightens below packet's signed 1500ms book ceiling.
    assert revalidate_authoritative_snapshots(_packet(), env=_env(), post_fn=post, max_snapshot_age_ms=300, now=NOW)["errors"] == []
    stale = revalidate_authoritative_snapshots(_packet(), env=_env(), post_fn=post, max_snapshot_age_ms=299, now=NOW)
    assert stale["errors"] == ["authoritative_hub_book_stale:board_lot", "authoritative_hub_book_stale:odd_lot"]

    # Headerless probe (GatewayLiveMarket._books) accepts explicit validated live_config ceiling.
    probe = _packet("buy", include_quote_max_age=False)
    assert revalidate_authoritative_snapshots(probe, env=_env(), post_fn=post, max_snapshot_age_ms=300, now=NOW)["errors"] == []
    probe_stale = revalidate_authoritative_snapshots(probe, env=_env(), post_fn=post, max_snapshot_age_ms=299, now=NOW)
    assert probe_stale["errors"] == ["authoritative_hub_book_stale:board_lot", "authoritative_hub_book_stale:odd_lot"]
