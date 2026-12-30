"""Structured 6-stage timing logs for OPB v3 arm replay (research telemetry only).

Zero-overhead when inactive (formal daily allocation and monthly training never enter
a replay timing scope). Emits only allowlisted scalar timing, count, and resource
fields — never stock symbols, weights, or monetary amounts.
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
import json
import logging
import resource
import sys
import time
from typing import Iterator

logger = logging.getLogger(__name__)


@dataclass
class DayTiming:
    signal_date: str
    n_arms: int = 0
    n_recs: int = 0
    status: str = 'unknown'
    rows_written: int = 0
    sessions: int = 0
    snapshot_gz_bytes: int = 0
    solved: bool = False
    read_plan_s: float = 0.0
    read_snapshot_d1_s: float = 0.0
    read_snapshot_gcs_s: float = 0.0
    read_snapshot_parse_s: float = 0.0
    input_digest_s: float = 0.0
    read_prices_s: float = 0.0
    build_model_s: float = 0.0
    highs_milp_s: float = 0.0
    milp_calls: int = 0
    post_calc_s: float = 0.0
    write_insert_v2_s: float = 0.0
    _wall_start: float = field(default_factory=time.perf_counter)
    _cpu_start: float = field(default_factory=time.process_time)

    def to_log_payload(self) -> dict[str, object]:
        wall_ms = round((time.perf_counter() - self._wall_start) * 1000.0, 1)
        cpu_ms = round((time.process_time() - self._cpu_start) * 1000.0, 1)
        return {
            'signal_date': str(self.signal_date),
            'status': str(self.status),
            'rows_written': int(self.rows_written),
            'sessions': int(self.sessions),
            'n_arms': int(self.n_arms),
            'n_recs': int(self.n_recs),
            'snapshot_gz_bytes': int(self.snapshot_gz_bytes),
            'openblas_num_threads': openblas_num_threads(),
            'read_plan_ms': round(self.read_plan_s * 1000.0, 1),
            'read_snapshot_d1_ms': round(self.read_snapshot_d1_s * 1000.0, 1),
            'read_snapshot_gcs_ms': round(self.read_snapshot_gcs_s * 1000.0, 1),
            'read_snapshot_parse_ms': round(self.read_snapshot_parse_s * 1000.0, 1),
            'input_digest_ms': round(self.input_digest_s * 1000.0, 1),
            'read_prices_ms': round(self.read_prices_s * 1000.0, 1),
            'build_model_ms': round(self.build_model_s * 1000.0, 1),
            'highs_milp_ms': round(self.highs_milp_s * 1000.0, 1),
            'milp_calls': int(self.milp_calls),
            'post_calc_ms': round(self.post_calc_s * 1000.0, 1),
            'write_insert_v2_ms': round(self.write_insert_v2_s * 1000.0, 1),
            'day_wall_ms': wall_ms,
            'day_cpu_ms': cpu_ms,
            'peak_rss_mb': peak_rss_mb(),
        }


@dataclass
class RunTiming:
    days_solved: int = 0
    days_cached: int = 0
    days_failed: int = 0
    days_total: int = 0
    _wall_start: float = field(default_factory=time.perf_counter)

    def to_log_payload(self) -> dict[str, object]:
        return {
            'run_wall_ms': round((time.perf_counter() - self._wall_start) * 1000.0, 1),
            'days_solved': int(self.days_solved),
            'days_cached': int(self.days_cached),
            'days_failed': int(self.days_failed),
            'days_total': int(self.days_total),
            'openblas_num_threads': openblas_num_threads(),
            'peak_rss_mb': peak_rss_mb(),
        }


_ACTIVE_DAY: ContextVar[DayTiming | None] = ContextVar('l4_opb_replay_day_timing', default=None)
_ACTIVE_RUN: ContextVar[RunTiming | None] = ContextVar('l4_opb_replay_run_timing', default=None)


def current_day_timing() -> DayTiming | None:
    return _ACTIVE_DAY.get()


def current_run_timing() -> RunTiming | None:
    return _ACTIVE_RUN.get()


def openblas_num_threads() -> int | None:
    try:
        from threadpoolctl import threadpool_info
        for info in threadpool_info():
            if info.get('internal_api') == 'openblas' or info.get('user_api') == 'blas':
                num = info.get('num_threads')
                if isinstance(num, int):
                    return num
    except Exception:
        return None
    return None


def peak_rss_mb() -> float:
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    divisor = (1024.0 * 1024.0) if sys.platform == 'darwin' else 1024.0
    return round(float(rss) / divisor, 1)


@contextmanager
def day_timing_scope(*, signal_date: str, n_arms: int) -> Iterator[DayTiming]:
    timing = DayTiming(signal_date=signal_date, n_arms=n_arms)
    token = _ACTIVE_DAY.set(timing)
    failed = False
    try:
        yield timing
    except BaseException:
        failed = True
        if timing.status == 'unknown':
            timing.status = 'failed'
        raise
    finally:
        _ACTIVE_DAY.reset(token)
        run_timing = _ACTIVE_RUN.get()
        if run_timing is not None:
            run_timing.days_total += 1
            if failed or timing.status == 'failed':
                run_timing.days_failed += 1
            elif timing.solved:
                run_timing.days_solved += 1
            else:
                run_timing.days_cached += 1
        logger.info(
            '[L4 OPB replay timing] %s',
            json.dumps(timing.to_log_payload(), sort_keys=True, separators=(',', ':')),
        )


@contextmanager
def run_timing_scope() -> Iterator[RunTiming]:
    run_timing = RunTiming()
    token = _ACTIVE_RUN.set(run_timing)
    try:
        yield run_timing
    finally:
        _ACTIVE_RUN.reset(token)
        logger.info(
            '[L4 OPB replay summary] %s',
            json.dumps(run_timing.to_log_payload(), sort_keys=True, separators=(',', ':')),
        )
