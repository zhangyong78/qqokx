from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from typing import Any


def build_anchored_vwap(
    candles: Iterable[dict[str, Any]], anchor_ms: int | None, *, step_ms: int,
) -> list[float | None]:
    """Compute HLC3 × volume anchored VWAP from raw candle dictionaries."""
    rows = list(candles)
    if not rows or anchor_ms is None:
        return [None] * len(rows)
    # Chart candle dictionaries store seconds. Only accept an anchor that is
    # inside a verified candle interval; never silently move it to a later bar.
    anchor_index = None
    for i, row in enumerate(rows):
        try:
            candle_ms = int(float(row.get("time", 0) or 0) * 1000)
        except (TypeError, ValueError):
            continue
        if candle_ms <= anchor_ms < candle_ms + max(1, int(step_ms)):
            anchor_index = i
            break
    if anchor_index is None:
        return [None] * len(rows)
    result: list[float | None] = [None] * len(rows)
    total_pv = 0.0
    total_volume = 0.0
    for index in range(anchor_index, len(rows)):
        row = rows[index]
        try:
            high, low, close, volume = (float(row[key]) for key in ("high", "low", "close", "volume"))
        except (KeyError, TypeError, ValueError):
            continue
        if not all(math.isfinite(value) for value in (high, low, close, volume)) or volume < 0:
            continue
        if volume > 0:
            total_pv += ((high + low + close) / 3.0) * volume
            total_volume += volume
        if total_volume > 0:
            result[index] = total_pv / total_volume
    return result


def cvd_segment_starts(
    times: Sequence[int], step_seconds: int, *, reset_each_day: bool = False,
) -> set[int]:
    """Return chart indices where accumulation and drawing must restart."""
    utc8_offset = 8 * 3600
    day_seconds = 24 * 3600
    return {
        index for index, (previous, current) in enumerate(zip(times, times[1:]), start=1)
        if (step_seconds > 0 and current - previous != step_seconds)
        or (reset_each_day and (previous + utc8_offset) // day_seconds != (current + utc8_offset) // day_seconds)
    }


def build_cvd_bars(
    candles: Iterable[dict[str, Any]],
    taker_volume: Iterable[dict[str, Any]],
    *,
    segment_starts: set[int] | None = None,
) -> tuple[list[float | None], list[float | None], int]:
    """Map OKX (timestamp, sellVol, buyVol) buckets to candle CVD and EMA(14).

    Missing expected buckets break the line; data is never fabricated as zero.
    Without explicit segment starts, contiguous data is accumulated continuously.
    """
    rows = list(candles)
    buckets: dict[int, tuple[float, float]] = {}
    for item in taker_volume:
        try:
            ts = int(item["ts"]) // 1000
            sell = float(item["sellVol"])
            buy = float(item["buyVol"])
        except (KeyError, TypeError, ValueError):
            continue
        if not all(math.isfinite(value) for value in (sell, buy)) or sell < 0 or buy < 0:
            continue
        buckets[ts] = (sell, buy)
    times = [int(row.get("time", 0) or 0) for row in rows]
    if segment_starts is None:
        step = min((b - a for a, b in zip(times, times[1:]) if b > a), default=0)
        segment_starts = cvd_segment_starts(times, step)
    cvd: list[float | None] = [None] * len(rows)
    ema: list[float | None] = [None] * len(rows)
    running = 0.0
    ema_value: float | None = None
    alpha = 2.0 / 15.0
    loaded = 0
    for index, ts in enumerate(times):
        volume = buckets.get(ts)
        if volume is None or index in segment_starts:
            running = 0.0
            ema_value = None
        if volume is None:
            continue
        sell, buy = volume
        running += buy - sell
        cvd[index] = running
        ema_value = running if ema_value is None else alpha * running + (1.0 - alpha) * ema_value
        ema[index] = ema_value
        loaded += 1
    return cvd, ema, loaded
