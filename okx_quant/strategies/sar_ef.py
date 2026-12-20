"""SAR E/F 的收盘决策与纸面成交。无网络、账户或下单依赖。"""
from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass
from decimal import Decimal

from okx_quant.candle_continuity import bar_step_ms
from okx_quant.indicators import ema, true_ranges
from okx_quant.models import Candle


HIGHER = {"1H": "4H", "4H": "1D"}


@dataclass(frozen=True)
class Plan:
    symbol: str
    bar: str
    version: str
    period: int
    risk: Decimal = Decimal("100")

    def __post_init__(self):
        if self.version not in ("E", "F") or self.bar not in ("1H", "4H", "1D", "1W"):
            raise ValueError("无效版本或周期")
        if self.version == "F" and self.bar not in HIGHER:
            raise ValueError("F 仅支持 1H 和 4H")
        if self.period not in (10, 15, 20) or not self.risk.is_finite() or self.risk <= 0:
            raise ValueError("ATR 必须为 10、15 或 20，风险金必须为正数")

    @property
    def higher(self):
        return HIGHER[self.bar] if self.version == "F" else None


PRESETS = {
    "XAU": Plan("XAU", "4H", "E", 10),
    "SOXL": Plan("SOXL", "1H", "E", 20),
    "NVDA": Plan("NVDA", "1H", "F", 20),
    "BTC": Plan("BTC", "4H", "E", 20),
    "ETH": Plan("ETH", "1H", "E", 20),
    "SOL": Plan("SOL", "4H", "F", 10),
    "DOGE": Plan("DOGE", "4H", "F", 20),
    "BNB": Plan("BNB", "1H", "F", 20),
}


def flips(rows: list[Candle]):
    """复现前次研究的初值、严格穿越和前两根极值限制。"""
    if len(rows) < 2 or not rows[1].confirmed:
        return
    up = rows[1].close >= rows[0].close
    sar = rows[0].low if up else rows[0].high
    extreme = rows[0].high if up else rows[0].low
    step = acceleration = Decimal("0.02")
    for i in range(1, len(rows)):
        bar = rows[i]
        if not bar.confirmed:
            break
        projected = sar + acceleration * (extreme - sar)
        prev = rows[max(0, i - 2):i]
        sar = (min(projected, *(c.low for c in prev)) if up
               else max(projected, *(c.high for c in prev)))
        if (up and bar.low < sar) or (not up and bar.high > sar):
            up = not up
            sar, extreme = extreme, bar.high if up else bar.low
            acceleration = step
            yield i, 1 if up else -1
        elif (up and bar.high > extreme) or (not up and bar.low < extreme):
            extreme = bar.high if up else bar.low
            acceleration = min(Decimal("0.2"), acceleration + step)


def validate(rows: list[Candle], bar: str):
    step = bar_step_ms(bar)
    for i, c in enumerate(rows):
        if i and c.ts - rows[i-1].ts != step:
            raise ValueError(f"{bar} K线缺失、重复或乱序，时间戳 {c.ts}")
        if not c.confirmed and i != len(rows) - 1:
            raise ValueError(f"{bar} 存在未确认的历史K线")
        if not all(v.is_finite() for v in (c.open, c.high, c.low, c.close)) or not (
            0 < c.low <= min(c.open, c.close) <= max(c.open, c.close) <= c.high
        ):
            raise ValueError(f"{bar} 无效价格，时间戳 {c.ts}")


def decisions(plan: Plan, rows: list[Candle], higher: list[Candle], *, allow_stale_higher: bool = False):
    validate(rows, plan.bar)
    confirmed = [c for c in rows if c.confirmed]
    if len(confirmed) < 51:
        raise ValueError(f"{plan.symbol} {plan.bar} 不足 51 根已收盘K线")
    if plan.higher:
        validate(higher, plan.higher)
        step = bar_step_ms(plan.higher)
        last_close = confirmed[-1].ts + bar_step_ms(plan.bar)
        last_confirmed = next((c for c in reversed(higher) if c.confirmed), None)
        if not allow_stale_higher and (last_confirmed is None or last_confirmed.ts + 2 * step <= last_close):
            raise ValueError(f"{plan.symbol} {plan.higher} 过滤数据缺失或过期")
        closed_times = [c.ts + step for c in higher if c.confirmed]
        available = [(higher[i].ts + step, side) for i, side in flips(higher)]
        times = [t for t, _ in available]
    else:
        averages = ema([c.close for c in confirmed], 50)
    ranges = true_ranges(confirmed)
    # 历史脚本用首根 TR 初始化，随后按 Wilder 递推。
    atr = ranges[0]
    turns = dict(flips(confirmed))
    for i, c in enumerate(confirmed):
        atr = (atr * (plan.period - 1) + ranges[i]) / plan.period
        if i < 50 or i not in turns:
            continue
        side = turns[i]
        t = c.ts + bar_step_ms(plan.bar)
        if plan.higher:
            k = bisect_right(times, t) - 1
            closed_index = bisect_right(closed_times, t) - 1
            allowed = (k >= 0 and available[k][1] == side and closed_index >= 0
                       and t - closed_times[closed_index] < step)
        else:
            allowed = side * (c.close - averages[i]) > 0
        qty = plan.risk / atr if allowed and atr > 0 else Decimal(0)
        yield i, side, qty


def simulate(plan: Plan, rows: list[Candle], higher: list[Candle], start: int, *, legacy=False):
    """仅在翻转后的下一根开盘模拟成交。未收盘末根只能提供开盘价。"""
    slip = Decimal(0) if legacy else Decimal("0.0003")
    taker = Decimal("0.00036")
    holding = pending = last_event = None
    trades = []
    peak = drawdown = net = Decimal(0)
    for i, side, qty in decisions(plan, rows, higher):
        t = rows[i].ts + bar_step_ms(plan.bar)
        if t < start:
            continue
        if i + 1 == len(rows):
            pending = dict(ts=t, close_existing=bool(holding), side=side if qty else 0, qty=qty)
            break
        raw = rows[i+1].open
        last_event = dict(ts=t, side=side, opened=bool(qty), closed=bool(holding))
        if holding:
            d, size = holding["side"], holding["qty"]
            price = raw * (1 - d * slip)
            exit_rate = taker if legacy or d < 0 else Decimal("0.00028")
            fees = holding["entry_fee"] + price * size * exit_rate
            profit = d * size * (price - holding["entry"]) - fees
            trades.append(dict(**holding, exit_ts=t, exit=price, fees=fees, pnl=profit))
            net += profit
            peak = max(peak, net)
            drawdown = max(drawdown, peak - net)
            holding = None
        if qty:
            entry = raw * (1 + side * slip)
            rate = taker if legacy or side < 0 else Decimal("0.0001")
            holding = dict(ts=t, side=side, qty=qty, entry=entry, entry_fee=entry * qty * rate)
    return dict(trades=trades, net=net, drawdown=drawdown, holding=holding,
                pending=pending, last_event=last_event)
