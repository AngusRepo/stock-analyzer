"""Fixed universal training lookback policy backed by trading:config (board#214)."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Literal

logger = logging.getLogger(__name__)

# R33 prep: leading sessions per stock that only feed 252-session features (ret252, 52w).
R33_FEATURE_WARMUP_SESSIONS = 252
R33_PREP_SUFFIX = "-r33w252"  # R33 preps never mix with exo131 expanded1280 preps.

DEFAULT_PRICE_LOOKBACK_SESSIONS = 1280
PRICE_LOOKBACK_SESSIONS_MIN = 252
PRICE_LOOKBACK_SESSIONS_MAX = 1600


@dataclass(frozen=True)
class TrainingLookback:
    sessions: int
    source: Literal["trading:config", "default"]
    profile: str


def load_trading_config_for_lookback() -> dict[str, Any]:
    """Load merged trading:config via canonical owner; degrade to {} (default 1280) on failure."""
    from services.trading_config_loader import load_merged_trading_config_with_contract

    try:
        result = load_merged_trading_config_with_contract()
    except Exception as exc:  # noqa: BLE001 - upstream outage degrades to default 1280 (SPEC §7).
        logger.warning(
            "[training_policy] trading:config unavailable; degrading lookback to default=%d: %s",
            DEFAULT_PRICE_LOOKBACK_SESSIONS,
            exc,
        )
        return {}
    if getattr(getattr(result, "contract", None), "degraded", False):
        logger.warning(
            "[training_policy] trading:config degraded while resolving lookback: %s",
            result.contract.to_dict(),
        )
    config = getattr(result, "config", None)
    return config if isinstance(config, dict) else {}


def resolve_training_lookback(
    trading_config: dict[str, Any] | None,
    model_profile_schema_version: str = "",
) -> TrainingLookback:
    """Resolve fixed price lookback sessions from trading:config.mlTraining.priceLookbackSessions.

    Missing or invalid values degrade to DEFAULT_PRICE_LOOKBACK_SESSIONS (1280) with a warning
    and never raise. All profiles share this single fixed lookback value (Wei 12/21 AQ Q1-Q3).
    """
    profile = str(model_profile_schema_version or "")
    if not isinstance(trading_config, dict):
        logger.warning(
            "[training_policy] trading_config missing or non-dict; using default price_lookback_sessions=%d (profile=%s)",
            DEFAULT_PRICE_LOOKBACK_SESSIONS,
            profile,
        )
        return TrainingLookback(
            sessions=DEFAULT_PRICE_LOOKBACK_SESSIONS,
            source="default",
            profile=profile,
        )

    ml_training = trading_config.get("mlTraining")
    if ml_training is None:
        logger.warning(
            "[training_policy] trading:config.mlTraining absent; using default price_lookback_sessions=%d (profile=%s)",
            DEFAULT_PRICE_LOOKBACK_SESSIONS,
            profile,
        )
        return TrainingLookback(
            sessions=DEFAULT_PRICE_LOOKBACK_SESSIONS,
            source="default",
            profile=profile,
        )
    if not isinstance(ml_training, dict):
        logger.warning(
            "[training_policy] invalid trading:config.mlTraining=%r (expected object); using default price_lookback_sessions=%d (profile=%s)",
            ml_training,
            DEFAULT_PRICE_LOOKBACK_SESSIONS,
            profile,
        )
        return TrainingLookback(
            sessions=DEFAULT_PRICE_LOOKBACK_SESSIONS,
            source="default",
            profile=profile,
        )

    raw = ml_training.get("priceLookbackSessions")
    if raw is None:
        logger.warning(
            "[training_policy] trading:config.mlTraining.priceLookbackSessions absent; using default=%d (profile=%s)",
            DEFAULT_PRICE_LOOKBACK_SESSIONS,
            profile,
        )
        return TrainingLookback(
            sessions=DEFAULT_PRICE_LOOKBACK_SESSIONS,
            source="default",
            profile=profile,
        )

    if (
        isinstance(raw, int)
        and not isinstance(raw, bool)
        and PRICE_LOOKBACK_SESSIONS_MIN <= raw <= PRICE_LOOKBACK_SESSIONS_MAX
    ):
        return TrainingLookback(sessions=raw, source="trading:config", profile=profile)

    logger.warning(
        "[training_policy] invalid trading:config.mlTraining.priceLookbackSessions=%r "
        "(expected int in [%d, %d]); using default=%d (profile=%s)",
        raw,
        PRICE_LOOKBACK_SESSIONS_MIN,
        PRICE_LOOKBACK_SESSIONS_MAX,
        DEFAULT_PRICE_LOOKBACK_SESSIONS,
        profile,
    )
    return TrainingLookback(
        sessions=DEFAULT_PRICE_LOOKBACK_SESSIONS,
        source="default",
        profile=profile,
    )


@dataclass(frozen=True)
class TrainingPolicy:
    price_lookback_sessions: int = DEFAULT_PRICE_LOOKBACK_SESSIONS
    source: Literal["trading:config", "default"] = "default"

    @classmethod
    def from_lookback(cls, lookback: TrainingLookback) -> "TrainingPolicy":
        return cls(
            price_lookback_sessions=lookback.sessions,
            source=lookback.source,
        )

    @classmethod
    def from_trading_config(
        cls,
        trading_config: dict[str, Any] | None,
        model_profile_schema_version: str = "",
    ) -> "TrainingPolicy":
        return cls.from_lookback(
            resolve_training_lookback(trading_config, model_profile_schema_version)
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "price_lookback_sessions": self.price_lookback_sessions,
            "source": self.source,
        }
