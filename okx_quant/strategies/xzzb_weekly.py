"""XZZB B: decisions at confirmed closes, fills only in the paper replay."""
from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass
from decimal import Decimal

from okx_quant.candle_continuity import bar_step_ms
from okx_quant.indicators import atr, ema
from okx_quant.models import Candle

PRESETS = {
    # Historical weekly-only CLI presets retained for scripts.xzzb_weekly.
    "BTC": ("1D", 10), "ETH": ("1D", 10), "SOL": ("1D", 10),
    "DOGE": ("4H", 20), "BNB": ("1D", 10), "XAU": ("4H", 15), "NVDA": ("1D", 15),
}
BEST_PRESETS = {
    "BTC": ("1H", 20), "ETH": ("1H", 14), "SOL": ("4H", 14),
    "DOGE": ("1H", 20), "BNB": ("1H", 10), "XAU": ("4H", 20), "NVDA": ("4H", 20),
}
FEE = Decimal("0.00036")
WEEK = bar_step_ms("1W")
XZZB_INTRADAY_BACKTEST_BARS = ("5m", "15m", "30m", "1H")


def backtest_confirmation_bar(bar: str, override: str | None = None) -> str:
    if bar in XZZB_INTRADAY_BACKTEST_BARS:
        default = "1D"
    elif bar in ("4H", "1D"):
        default = "1W"
    else:
        raise ValueError(f"XZZB B 回测不支持周期 {bar}")
    higher = override or default
    if higher not in ("1D", "1W") or bar_step_ms(higher) <= bar_step_ms(bar):
        raise ValueError("XZZB B 过滤周期必须是高于交易周期的日线或周线")
    return higher


def colors(rows: list[Candle]) -> list[int]:
    """Red = 1, green = -1. Seed EMA with the first value like the chart."""
    a, b = [], []
    for i, row in enumerate(rows):
        window = rows[max(0, i - 29):i + 1]
        lo = min(c.low for c in window)
        hi = max(c.high for c in window)
        a.append((row.close - lo) / (hi - lo) * 10000 if hi > lo else Decimal(0))
        b.append((hi - row.close) / (hi - lo) * 10000 if hi > lo else Decimal(0))
    trend = ema([c.close for c in rows], 50)
    return [1 if x >= y and row.close >= z else -1
            for x, y, z, row in zip(ema(a, 2), ema(b, 250), trend, rows)]


@dataclass(frozen=True)
class Signal:
    ts: int
    week_end: int
    weekly: int
    local: int
    target: int
    size: Decimal


@dataclass(frozen=True)
class Position:
    ts: int
    side: int
    price: Decimal
    size: Decimal

    def pnl(self, price: Decimal, *, closed: bool) -> Decimal:
        fees = (self.price + (price if closed else 0)) * FEE
        return ((price - self.price) * self.side - fees) * self.size


def confirmed(rows: list[Candle], step: int, until: int) -> list[Candle]:
    data = [r for r in rows if r.confirmed and r.ts + step <= until]
    if not data:
        raise ValueError("没有可用的已收盘 K 线")
    if any(b.ts - a.ts != step for a, b in zip(data, data[1:])):
        raise ValueError("K 线缺失、重复或未按时间排序")
    for r in data:
        if not (0 < r.low <= min(r.open, r.close) <= max(r.open, r.close) <= r.high):
            raise ValueError(f"K 线价格异常 {r.ts}")
    return data


def aligned_targets(
    higher: list[Candle], rows: list[Candle], bar: str, *, higher_bar: str = "1W"
) -> list[int | None]:
    """Only use higher-period candles whose close is known at decision time."""
    step = bar_step_ms(bar)
    higher_step = bar_step_ms(higher_bar)
    ends = [candle.ts + higher_step for candle in higher]
    higher_colors, local_colors = colors(higher), colors(rows)
    result = []
    for row, local in zip(rows, local_colors):
        ts = row.ts + step
        j = bisect_right(ends, ts) - 1
        if j < 0 or ts >= ends[j] + higher_step:
            result.append(None)
        else:
            result.append(local if local == higher_colors[j] else 0)
    return result


def replay(weekly: list[Candle], rows: list[Candle], bar: str, period: int,
           risk: Decimal, start: int, until: int):
    """Return closed trades, current paper position, last pending signal and mark."""
    if bar not in ("1D", "4H") or period not in (10, 14, 15, 20):
        raise ValueError("周期仅支持 4H/1D，ATR 仅支持 10/14/15/20")
    if not risk.is_finite() or risk <= 0 or start >= until:
        raise ValueError("风险基准必须为正，起点须早于终点")
    step = bar_step_ms(bar)
    weeks = confirmed(weekly, WEEK, until)
    data = confirmed(rows, step, until)
    ends = [w.ts + WEEK for w in weeks]
    wc, lc, av = colors(weeks), colors(data), atr(data, period)
    position = signal = None
    trades = []
    for i in range(period - 1, len(data)):
        ts = data[i].ts + step
        if ts < start:
            continue
        j = bisect_right(ends, ts) - 1
        if j < 0:
            continue
        if ts >= ends[j] + WEEK:
            raise ValueError("缺少最新已收盘周线")
        target = lc[i] if lc[i] == wc[j] else 0
        if target and (position is None or position.side != target):
            if not av[i] or av[i] <= 0:
                raise ValueError("ATR 无效，无法定仓")
            size = risk / av[i]
        else:
            size = position.size if target else Decimal(0)
        signal = Signal(ts, ends[j], wc[j], lc[i], target, size)
        if i + 1 == len(data):
            break  # No following open in this replay. Never invent a fill.
        price = data[i + 1].open
        if position and position.side != target:
            trades.append((position, ts, price, position.pnl(price, closed=True)))
            position = None
        if target and not position:
            position = Position(ts, target, price, size)
    if signal is None:
        raise ValueError("数据不足，尚不能生成信号")
    return trades, position, signal, data[-1].close
