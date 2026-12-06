from __future__ import annotations

import bisect
from dataclasses import dataclass
from decimal import Decimal

from okx_quant.indicators import moving_average
from okx_quant.models import Candle, DailyFilterBoundary, MovingAverageType, StrategyConfig
from okx_quant.timeframe import closed_candle_available_timestamps


DAY_MS = 86_400_000
HOUR_MS = 3_600_000
_BOUNDARY_OFFSET_MS: dict[DailyFilterBoundary, int] = {
    "exchange": 0,
    "bjt_08": 0,
    "bjt_00": 16 * HOUR_MS,
}
_BJT_00_ANCHOR_MS = _BOUNDARY_OFFSET_MS["bjt_00"]


def uses_best_parameter_v2_daily_ma50(config: StrategyConfig) -> bool:
    """Identify only the V2 one-hour MA50 gate profiles."""
    return bool(
        config.uses_daily_filter()
        and str(config.bar or "").strip().upper() == "1H"
        and str(config.daily_filter_boundary or "").strip().lower() == "bjt_00"
        and str(config.daily_filter_mode or "").strip().lower() == "close_vs_ma"
        and str(config.daily_filter_scope or "").strip().lower() == "both"
        and str(config.daily_filter_ma_type or "").strip().lower() == "ma"
        and int(config.daily_filter_period) == 50
        and config.strategy_id in {"ema_dynamic_order_long", "ema55_slope_short"}
    )


def build_confirmed_bjt_ma50_bias(decision_ts: int | list[int], daily_candles: list[Candle]) -> str | list[str]:
    """Return as-of BJT-midnight SMA50 bias, requiring 50 contiguous confirmed days."""
    ordered = sorted((c for c in daily_candles if c.confirmed), key=lambda c: int(c.ts))
    day_by_ts = {int(c.ts): c for c in ordered}
    sums: dict[int, Decimal] = {}
    rolling_sum = Decimal("0")
    for index, candle in enumerate(ordered):
        rolling_sum += candle.close
        if index >= 50:
            rolling_sum -= ordered[index - 50].close
        if index >= 49:
            window = ordered[index - 49:index + 1]
            if all(int(b.ts) - int(a.ts) == DAY_MS for a, b in zip(window, window[1:])):
                sums[int(candle.ts)] = rolling_sum

    def bias_at(timestamp: int) -> str:
        latest_required_ts = ((timestamp - _BJT_00_ANCHOR_MS) // DAY_MS) * DAY_MS + _BJT_00_ANCHOR_MS - DAY_MS
        candle = day_by_ts.get(latest_required_ts)
        total = sums.get(latest_required_ts)
        if candle is None or total is None:
            return "neutral"
        average = total / Decimal(50)
        if candle.close > average:
            return "long"
        if candle.close < average:
            return "short"
        return "neutral"

    if isinstance(decision_ts, int):
        return bias_at(decision_ts)
    return [bias_at(int(timestamp)) for timestamp in decision_ts]


@dataclass(frozen=True)
class AggregatedDailyAudit:
    bucket_open_ts: int
    hours_in_bucket: int
    first_hour_ts: int
    last_hour_ts: int
    is_full_24h: bool


def daily_boundary_anchor_offset_ms(boundary: DailyFilterBoundary) -> int:
    return _BOUNDARY_OFFSET_MS.get(boundary, 0)


def aggregate_candles_to_daily_boundary(
    candles: list[Candle],
    *,
    boundary: DailyFilterBoundary = "exchange",
) -> tuple[list[Candle], list[AggregatedDailyAudit]]:
    if not candles:
        return [], []
    anchor_offset_ms = daily_boundary_anchor_offset_ms(boundary)
    buckets: dict[int, list[Candle]] = {}
    for candle in candles:
        bucket_ts = ((int(candle.ts) - anchor_offset_ms) // DAY_MS) * DAY_MS + anchor_offset_ms
        buckets.setdefault(bucket_ts, []).append(candle)

    aggregated: list[Candle] = []
    audits: list[AggregatedDailyAudit] = []
    for bucket_ts in sorted(buckets):
        group = sorted(buckets[bucket_ts], key=lambda item: int(item.ts))
        aggregated.append(
            Candle(
                ts=int(bucket_ts),
                open=group[0].open,
                high=max(item.high for item in group),
                low=min(item.low for item in group),
                close=group[-1].close,
                volume=sum((item.volume for item in group), Decimal("0")),
                confirmed=all(item.confirmed for item in group),
            )
        )
        audits.append(
            AggregatedDailyAudit(
                bucket_open_ts=int(bucket_ts),
                hours_in_bucket=len(group),
                first_hour_ts=int(group[0].ts),
                last_hour_ts=int(group[-1].ts),
                is_full_24h=len(group) == 24,
            )
        )
    return aggregated, audits


def build_daily_close_vs_ma_bias(
    entry_candles: list[Candle],
    daily_candles: list[Candle],
    *,
    ma_type: MovingAverageType | str,
    period: int,
) -> list[str]:
    if not entry_candles or not daily_candles or period <= 0:
        return ["neutral"] * len(entry_candles)
    closes = [candle.close for candle in daily_candles]
    line_values = moving_average(closes, int(period), ma_type)
    available_ts = closed_candle_available_timestamps(daily_candles)
    bias: list[str] = []
    for entry_candle in entry_candles:
        index = bisect.bisect_right(available_ts, int(entry_candle.ts)) - 1
        if index < 0 or index >= len(line_values):
            bias.append("neutral")
            continue
        line_value = line_values[index]
        if line_value is None:
            bias.append("neutral")
            continue
        daily_close = daily_candles[index].close
        if daily_close > line_value:
            bias.append("long")
        elif daily_close < line_value:
            bias.append("short")
        else:
            bias.append("neutral")
    return bias


def build_daily_weak_day_flags(entry_candles: list[Candle], daily_candles: list[Candle]) -> list[bool]:
    if not entry_candles or not daily_candles:
        return [False] * len(entry_candles)
    available_ts = closed_candle_available_timestamps(daily_candles)
    flags: list[bool] = []
    for entry_candle in entry_candles:
        index = bisect.bisect_right(available_ts, int(entry_candle.ts)) - 1
        if index < 0 or index >= len(daily_candles):
            flags.append(False)
            continue
        daily_candle = daily_candles[index]
        flags.append(bool(daily_candle.close < daily_candle.open))
    return flags
