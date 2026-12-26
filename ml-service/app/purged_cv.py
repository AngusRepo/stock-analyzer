"""Purged time-series cross validation with optional dynamic embargo.

Financial labels often look forward several days. A normal time split can leak
future label information across the train/test boundary. Purged CV removes an
embargo gap between train and test windows and keeps the split expanding-only.

References:
- Lopez de Prado, Advances in Financial Machine Learning, Chapter 7.
- Purged / embargoed time-series validation used in quantitative finance.
"""

from __future__ import annotations

from itertools import combinations
from math import comb
from typing import Iterator

import numpy as np


def dynamic_embargo_days(
    n_dates: int,
    *,
    base_days: int = 10,
    embargo_pct: float | None = None,
    max_days: int | None = 20,
) -> int:
    """Return a date-count-aware embargo without weakening the baseline.

    `base_days` preserves legacy behavior. `embargo_pct` lets longer training
    histories use a wider purge gap while `max_days` prevents runaway cost.
    """

    base = max(0, int(base_days))
    if embargo_pct is None or embargo_pct <= 0 or n_dates <= 0:
        return base
    pct_days = int(np.ceil(n_dates * float(embargo_pct)))
    resolved = max(base, pct_days)
    if max_days is not None:
        resolved = min(resolved, max(0, int(max_days)))
    return resolved


def cpcv_split_count(*, n_groups: int, n_test_groups: int) -> int:
    """Return the number of CPCV train/test combinations."""

    if n_groups <= 0 or n_test_groups <= 0 or n_test_groups >= n_groups:
        raise ValueError("n_groups must be positive and 0 < n_test_groups < n_groups")
    return comb(n_groups, n_test_groups)


class PurgedTimeSeriesCV:
    """Purged expanding-window CV with an embargo gap."""

    def __init__(
        self,
        n_splits: int = 5,
        embargo_days: int = 10,
        min_train_ratio: float = 0.3,
        embargo_pct: float | None = None,
        max_embargo_days: int | None = 20,
    ):
        self.n_splits = n_splits
        self.embargo_days = embargo_days
        self.min_train_ratio = min_train_ratio
        self.embargo_pct = embargo_pct
        self.max_embargo_days = max_embargo_days

    def split(
        self,
        X: np.ndarray,
        y: np.ndarray,
        dates: np.ndarray,
        *,
        score_only: np.ndarray | None = None,
    ) -> Iterator[tuple[np.ndarray, np.ndarray]]:
        """Generate train/test indices with purged embargo."""

        n_samples = len(X)
        if len(y) != n_samples or len(dates) != n_samples:
            raise ValueError("X, y, and dates must have the same length")
        if score_only is not None:
            so_mask = np.asarray(score_only, dtype=bool).reshape(-1)
            if len(so_mask) != n_samples:
                raise ValueError("dates_score_only_length_mismatch")
        else:
            so_mask = np.zeros(n_samples, dtype=bool)
        trainable_mask = ~so_mask

        unique_dates = np.sort(np.unique(dates[trainable_mask]))
        n_dates = len(unique_dates)
        embargo_days = dynamic_embargo_days(
            n_dates,
            base_days=self.embargo_days,
            embargo_pct=self.embargo_pct,
            max_days=self.max_embargo_days,
        )

        if n_dates < self.n_splits + embargo_days:
            raise ValueError(
                f"Not enough unique dates ({n_dates}) for {self.n_splits} splits "
                f"with {embargo_days} embargo days"
            )

        date_to_idx: dict[str, list[int]] = {}
        for i, d in enumerate(dates):
            if so_mask[i]:
                continue
            date_to_idx.setdefault(str(d), []).append(i)

        min_train_dates = max(int(n_dates * self.min_train_ratio), 20)
        available_test_dates = n_dates - min_train_dates - embargo_days
        test_size = max(available_test_dates // self.n_splits, 5)

        for fold in range(self.n_splits):
            test_end_idx = n_dates - fold * test_size
            test_start_idx = test_end_idx - test_size
            embargo_start_idx = test_start_idx - embargo_days
            train_end_idx = embargo_start_idx

            if train_end_idx < min_train_dates or test_start_idx < 0:
                continue

            train_dates = unique_dates[:train_end_idx]
            test_dates = unique_dates[test_start_idx:test_end_idx]

            train_idx: list[int] = []
            for d in train_dates:
                train_idx.extend(date_to_idx.get(str(d), []))

            test_idx: list[int] = []
            for d in test_dates:
                test_idx.extend(date_to_idx.get(str(d), []))

            if len(train_idx) < 100 or len(test_idx) < 50:
                continue

            yield np.array(sorted(train_idx)), np.array(sorted(test_idx))

    def get_n_splits(self) -> int:
        return self.n_splits

    def __repr__(self) -> str:
        return (
            "PurgedTimeSeriesCV("
            f"n_splits={self.n_splits}, embargo_days={self.embargo_days}, "
            f"embargo_pct={self.embargo_pct}, max_embargo_days={self.max_embargo_days})"
        )


class CombinatorialPurgedCV:
    """Combinatorial Purged CV (CPCV) for financial model validation.

    Dates are split into contiguous groups. Each split chooses a combination of
    groups as test data and purges training dates within the embargo window of
    any test date. This gives model-level OOS evidence beyond a single
    walk-forward path.
    """

    def __init__(
        self,
        *,
        n_groups: int = 6,
        n_test_groups: int = 2,
        embargo_days: int = 10,
        embargo_pct: float | None = None,
        max_embargo_days: int | None = 20,
        min_train_groups: int = 2,
    ) -> None:
        if n_groups <= 1:
            raise ValueError("n_groups must be greater than 1")
        if n_test_groups <= 0 or n_test_groups >= n_groups:
            raise ValueError("n_test_groups must satisfy 0 < n_test_groups < n_groups")
        self.n_groups = int(n_groups)
        self.n_test_groups = int(n_test_groups)
        self.embargo_days = int(embargo_days)
        self.embargo_pct = embargo_pct
        self.max_embargo_days = max_embargo_days
        self.min_train_groups = int(min_train_groups)

    def split(
        self,
        X: np.ndarray,
        y: np.ndarray,
        dates: np.ndarray,
        *,
        score_only: np.ndarray | None = None,
    ) -> Iterator[tuple[np.ndarray, np.ndarray]]:
        """Generate CPCV train/test indices with purged embargo."""

        n_samples = len(X)
        if len(y) != n_samples or len(dates) != n_samples:
            raise ValueError("X, y, and dates must have the same length")
        if score_only is not None:
            so_mask = np.asarray(score_only, dtype=bool).reshape(-1)
            if len(so_mask) != n_samples:
                raise ValueError("dates_score_only_length_mismatch")
        else:
            so_mask = np.zeros(n_samples, dtype=bool)
        trainable_mask = ~so_mask

        unique_dates = np.sort(np.unique(dates[trainable_mask]))
        if len(unique_dates) < self.n_groups:
            raise ValueError(
                f"Not enough unique dates ({len(unique_dates)}) for {self.n_groups} CPCV groups"
            )

        resolved_embargo = dynamic_embargo_days(
            len(unique_dates),
            base_days=self.embargo_days,
            embargo_pct=self.embargo_pct,
            max_days=self.max_embargo_days,
        )
        groups = [np.array(group) for group in np.array_split(unique_dates, self.n_groups) if len(group)]
        if len(groups) != self.n_groups:
            raise ValueError("Unable to build non-empty CPCV date groups")

        date_to_pos = {str(date): pos for pos, date in enumerate(unique_dates)}
        date_to_idx: dict[str, list[int]] = {}
        for idx, date in enumerate(dates):
            if so_mask[idx]:
                continue
            date_to_idx.setdefault(str(date), []).append(idx)

        for test_group_ids in combinations(range(self.n_groups), self.n_test_groups):
            train_group_ids = [gid for gid in range(self.n_groups) if gid not in test_group_ids]
            if len(train_group_ids) < self.min_train_groups:
                continue

            test_dates = {
                str(date)
                for gid in test_group_ids
                for date in groups[gid]
            }
            test_positions = {date_to_pos[date] for date in test_dates}
            train_dates: set[str] = set()
            for gid in train_group_ids:
                for date in groups[gid]:
                    text_date = str(date)
                    pos = date_to_pos[text_date]
                    if all(abs(pos - test_pos) > resolved_embargo for test_pos in test_positions):
                        train_dates.add(text_date)

            train_idx = [
                row
                for date in train_dates
                for row in date_to_idx.get(date, [])
            ]
            test_idx = [
                row
                for date in test_dates
                for row in date_to_idx.get(date, [])
            ]

            if not train_idx or not test_idx:
                continue
            yield np.array(sorted(train_idx)), np.array(sorted(test_idx))

    def get_n_splits(self) -> int:
        return cpcv_split_count(n_groups=self.n_groups, n_test_groups=self.n_test_groups)

    def __repr__(self) -> str:
        return (
            "CombinatorialPurgedCV("
            f"n_groups={self.n_groups}, n_test_groups={self.n_test_groups}, "
            f"embargo_days={self.embargo_days}, embargo_pct={self.embargo_pct}, "
            f"max_embargo_days={self.max_embargo_days})"
        )


def purged_train_test_masks(
    dates: np.ndarray,
    test_ratio: float = 0.2,
    embargo_days: int = 10,
    embargo_pct: float | None = None,
    max_embargo_days: int | None = 20,
    score_only: np.ndarray | None = None,
) -> tuple[np.ndarray, np.ndarray, int]:
    """Compute boolean train/test masks for a single purged split without copying X.

    When `score_only` is provided (Card #981), `score_only` rows are strictly excluded from BOTH
    inner training (`train_mask`) and inner validation (`test_mask`) and from the split calendar.
    """
    if score_only is not None:
        so_mask = np.asarray(score_only, dtype=bool).reshape(-1)
        if len(so_mask) != len(dates):
            raise ValueError("dates_score_only_length_mismatch")
        trainable_mask = ~so_mask
    else:
        trainable_mask = np.ones(len(dates), dtype=bool)

    unique_dates = np.sort(np.unique(dates[trainable_mask]))
    n_dates = len(unique_dates)
    resolved_embargo = dynamic_embargo_days(
        n_dates,
        base_days=embargo_days,
        embargo_pct=embargo_pct,
        max_days=max_embargo_days,
    )

    cutoff_idx = int(n_dates * (1 - test_ratio))
    embargo_end_idx = min(cutoff_idx + resolved_embargo, n_dates)

    train_dates = set(str(d) for d in unique_dates[:cutoff_idx])
    test_dates = set(str(d) for d in unique_dates[embargo_end_idx:])

    train_mask = np.array([str(d) in train_dates for d in dates], dtype=bool) & trainable_mask
    test_mask = np.array([str(d) in test_dates for d in dates], dtype=bool) & trainable_mask

    embargo_count = int((trainable_mask & ~train_mask & ~test_mask).sum())
    print(
        f"[PurgedSplit] train={train_mask.sum()}, embargo={embargo_count} "
        f"({resolved_embargo}d), test={test_mask.sum()}"
    )
    return train_mask, test_mask, resolved_embargo


def purged_train_test_split(
    X: np.ndarray,
    y: np.ndarray,
    dates: np.ndarray,
    test_ratio: float = 0.2,
    embargo_days: int = 10,
    embargo_pct: float | None = None,
    max_embargo_days: int | None = 20,
    score_only: np.ndarray | None = None,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Single purged train/test split for final training."""

    train_mask, test_mask, _ = purged_train_test_masks(
        dates,
        test_ratio=test_ratio,
        embargo_days=embargo_days,
        embargo_pct=embargo_pct,
        max_embargo_days=max_embargo_days,
        score_only=score_only,
    )

    return (
        X[train_mask],
        y[train_mask],
        dates[train_mask],
        X[test_mask],
        y[test_mask],
        dates[test_mask],
    )


def purged_explicit_walk_forward_indices(
    dates: np.ndarray,
    *,
    train_start: str,
    train_end: str,
    test_start: str,
    test_end: str,
    label_horizon_days: int,
    label_known_dates: np.ndarray | None = None,
    score_only: np.ndarray | None = None,
) -> tuple[np.ndarray, np.ndarray, dict[str, object]]:
    """Build explicit walk-forward indices without leaking unresolved labels.

    New prep artifacts provide the actual per-symbol ``label_known_dates``. Legacy
    artifacts can only use the observed-trading-date horizon approximation and are
    explicitly marked as such in metadata. When ``score_only`` is supplied (Card #981),
    rows with ``score_only=True`` are explicitly excluded from ``train_mask`` regardless
    of their ``label_known_date``, while remaining included in ``test_mask`` for scoring.
    """

    if label_horizon_days < 1:
        raise ValueError("label_horizon_days_must_be_positive")
    if train_start > train_end:
        raise ValueError("train_range_invalid")
    if test_start > test_end:
        raise ValueError("test_range_invalid")
    if train_end >= test_start:
        raise ValueError("walk_forward_ranges_overlap_or_unsorted")

    dates_str = np.asarray(dates).astype(str)
    if score_only is not None:
        score_only_mask = np.asarray(score_only, dtype=bool).reshape(-1)
        if len(score_only_mask) != len(dates_str):
            raise ValueError("dates_score_only_length_mismatch")
    else:
        score_only_mask = np.zeros(len(dates_str), dtype=bool)
    trainable_mask = ~score_only_mask

    unique_dates = np.sort(np.unique(dates_str))
    date_position = {date: position for position, date in enumerate(unique_dates)}

    requested_train_mask = (dates_str >= train_start) & (dates_str <= train_end)
    trainable_requested_train_mask = requested_train_mask & trainable_mask
    test_mask = (dates_str >= test_start) & (dates_str <= test_end)
    requested_train_dates = np.sort(np.unique(dates_str[trainable_requested_train_mask]))
    test_dates = np.sort(np.unique(dates_str[test_mask]))
    if not len(requested_train_dates):
        raise ValueError("walk_forward_train_range_empty")
    if not len(test_dates):
        raise ValueError("walk_forward_test_range_empty")

    first_test_date = str(test_dates[0])
    first_test_position = date_position[first_test_date]
    if label_known_dates is not None:
        if len(label_known_dates) != len(dates_str):
            raise ValueError("dates_label_known_dates_length_mismatch")
        label_known_str = np.asarray(label_known_dates).astype(str)
        label_known_valid = ~np.isin(label_known_str, ["", "None", "nan", "NaT"])
        train_mask = trainable_requested_train_mask & label_known_valid & (label_known_str < first_test_date)
        purge_method = "actual_label_known_date"
        train_label_known_max = max(label_known_str[train_mask].tolist()) if train_mask.any() else None
    else:
        safe_train_dates = {
            str(date)
            for date in requested_train_dates
            if date_position[str(date)] + label_horizon_days < first_test_position
        }
        train_mask = trainable_requested_train_mask & np.isin(dates_str, list(safe_train_dates))
        purge_method = "observed_date_horizon_approximation"
        train_label_known_max = None
    effective_train_dates = np.sort(np.unique(dates_str[train_mask]))
    if not len(effective_train_dates):
        raise ValueError("walk_forward_train_empty_after_label_purge")

    purged_mask = trainable_requested_train_mask & ~train_mask
    metadata: dict[str, object] = {
        "method": "walk_forward_explicit_label_purged",
        "purged": True,
        "purge_method": purge_method,
        "actual_label_known_date_required": label_known_dates is not None,
        "label_horizon_days": int(label_horizon_days),
        "requested_train_range": [train_start, train_end],
        "effective_train_range": [str(effective_train_dates[0]), str(effective_train_dates[-1])],
        "test_range": [str(test_dates[0]), str(test_dates[-1])],
        "purged_date_count": int(len(requested_train_dates) - len(effective_train_dates)),
        "purged_row_count": int(purged_mask.sum()),
    }
    if score_only is not None:
        metadata["score_only_excluded_from_train_rows"] = int((requested_train_mask & score_only_mask).sum())
    if train_label_known_max is not None:
        # Fold receipt evidence: the latest label the fitted model actually saw.
        metadata["train_label_known_max"] = train_label_known_max

    return np.flatnonzero(train_mask), np.flatnonzero(test_mask), metadata


def purged_explicit_walk_forward_split(
    X: np.ndarray,
    y: np.ndarray,
    dates: np.ndarray,
    *,
    train_start: str,
    train_end: str,
    test_start: str,
    test_end: str,
    label_horizon_days: int,
    label_known_dates: np.ndarray | None = None,
    score_only: np.ndarray | None = None,
) -> tuple[
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    dict[str, object],
]:
    """Split arrays using the shared point-in-time walk-forward contract."""

    if len(X) != len(y) or len(X) != len(dates):
        raise ValueError("X_y_dates_length_mismatch")
    train_idx, test_idx, metadata = purged_explicit_walk_forward_indices(
        dates,
        train_start=train_start,
        train_end=train_end,
        test_start=test_start,
        test_end=test_end,
        label_horizon_days=label_horizon_days,
        label_known_dates=label_known_dates,
        score_only=score_only,
    )
    return (
        X[train_idx],
        y[train_idx],
        dates[train_idx],
        X[test_idx],
        y[test_idx],
        dates[test_idx],
        metadata,
    )
