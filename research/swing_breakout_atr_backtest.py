from __future__ import annotations

import argparse
import csv
import html
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DB_PATH = Path(r"D:\qqokx_data\cache\candle_store.db")
ASSETS = ("BTC", "ETH", "SOL", "DOGE", "BNB", "OKB")
PERIODS = {"1H": (3_600_000, 24), "4H": (14_400_000, 6), "1D": (86_400_000, 1)}
HORIZONS_DAYS = (7, 14, 30, 60)
PIVOT_BARS = 2
ATR_PERIOD = 14
ATR_MULTIPLIER = 1.0
TARGET_PCT = 0.03
RISK_USDT = 100.0
MAKER_FEE = 0.00015
TAKER_FEE = 0.00036
SHANGHAI_TZ = timezone(timedelta(hours=8))


@dataclass
class Event:
    index: int
    side: str
    stop: float
    pivot: float
    atr: float


def load_rows(db_path: Path, inst_id: str, bar: str) -> list[tuple[int, float, float, float, float]]:
    uri = db_path.as_uri() + "?mode=ro"
    with sqlite3.connect(uri, uri=True) as con:
        rows = con.execute(
            """SELECT ts, open, high, low, close FROM candles
               WHERE inst_id=? AND bar=? AND confirmed=1 ORDER BY ts""",
            (inst_id, bar),
        ).fetchall()
    return [(int(ts), float(op), float(hi), float(lo), float(cl)) for ts, op, hi, lo, cl in rows]


def wilder_atr(rows: list[tuple[int, float, float, float, float]], period: int) -> list[float | None]:
    trs: list[float] = []
    previous_close: float | None = None
    for _, _, high, low, close in rows:
        tr = high - low if previous_close is None else max(high - low, abs(high - previous_close), abs(low - previous_close))
        trs.append(tr)
        previous_close = close
    result: list[float | None] = [None] * len(rows)
    if len(trs) < period:
        return result
    value = sum(trs[:period]) / period
    result[period - 1] = value
    for index in range(period, len(trs)):
        value = (value * (period - 1) + trs[index]) / period
        result[index] = value
    return result


def build_events(
    rows: list[tuple[int, float, float, float, float]],
    *,
    pivot_bars: int = PIVOT_BARS,
    atr_period: int = ATR_PERIOD,
    atr_multiplier: float = ATR_MULTIPLIER,
) -> list[Event]:
    atrs = wilder_atr(rows, atr_period)
    highs = [row[2] for row in rows]
    lows = [row[3] for row in rows]
    closes = [row[4] for row in rows]
    last_high: float | None = None
    last_low: float | None = None
    state = 0
    events: list[Event] = []
    for index in range(pivot_bars * 2, len(rows)):
        pivot_index = index - pivot_bars
        start = index - pivot_bars * 2
        high_window = highs[start : index + 1]
        low_window = lows[start : index + 1]
        if highs[pivot_index] == max(high_window) and high_window.count(highs[pivot_index]) == 1:
            last_high = highs[pivot_index]
        if lows[pivot_index] == min(low_window) and low_window.count(lows[pivot_index]) == 1:
            last_low = lows[pivot_index]

        up = last_high is not None and closes[index] > last_high
        down = last_low is not None and closes[index] < last_low
        if up == down:
            continue
        new_state = 1 if up else -1
        if new_state == state:
            continue
        state = new_state
        atr_value = atrs[index]
        pivot = last_low if state > 0 else last_high
        if atr_value is None or pivot is None:
            continue
        stop = pivot - atr_multiplier * atr_value if state > 0 else pivot + atr_multiplier * atr_value
        entry_ref = rows[index][4]
        if stop <= 0 or (state > 0 and stop >= entry_ref) or (state < 0 and stop <= entry_ref):
            continue
        events.append(Event(index, "long" if state > 0 else "short", stop, pivot, atr_value))
    return events


def _exit_on_bar(
    side: str,
    open_price: float,
    high: float,
    low: float,
    stop: float,
    target: float,
) -> tuple[str, float] | None:
    if side == "long":
        if open_price <= stop:
            return "atr_stop", open_price
        if open_price >= target:
            return "target_3pct", target
        hit_stop, hit_target = low <= stop, high >= target
    else:
        if open_price >= stop:
            return "atr_stop", open_price
        if open_price <= target:
            return "target_3pct", target
        hit_stop, hit_target = high >= stop, low <= target
    if hit_stop:
        return "atr_stop_same_bar_ambiguous" if hit_target else "atr_stop", stop
    if hit_target:
        return "target_3pct", target
    return None


def run_backtest(
    inst_id: str,
    bar: str,
    rows: list[tuple[int, float, float, float, float]],
    events: list[Event],
    *,
    horizon_days: int,
) -> list[dict[str, object]]:
    if not rows:
        return []
    ms_per_bar, bars_per_day = PERIODS[bar]
    max_bars = horizon_days * bars_per_day
    by_index = {event.index: event for event in events}
    trades: list[dict[str, object]] = []
    position: dict[str, object] | None = None
    pending: Event | None = None
    for index, row in enumerate(rows):
        ts, open_price, high, low, close = row
        if pending is not None and position is None:
            entry = open_price
            side = pending.side
            risk_per_unit = abs(entry - pending.stop)
            if risk_per_unit > 0:
                target = entry * (1 + TARGET_PCT if side == "long" else 1 - TARGET_PCT)
                position = {
                    "inst_id": inst_id,
                    "bar": bar,
                    "side": side,
                    "signal_index": pending.index,
                    "signal_ts": rows[pending.index][0],
                    "entry_index": index,
                    "entry_ts": ts,
                    "entry": entry,
                    "stop": pending.stop,
                    "pivot": pending.pivot,
                    "atr": pending.atr,
                    "target": target,
                    "qty": RISK_USDT / risk_per_unit,
                    "max_fav": 0.0,
                    "max_adv": 0.0,
                }
            pending = None

        if position is not None:
            side = str(position["side"])
            entry = float(position["entry"])
            if side == "long":
                position["max_fav"] = max(float(position["max_fav"]), (high - entry) / entry)
                position["max_adv"] = max(float(position["max_adv"]), (entry - low) / entry)
            else:
                position["max_fav"] = max(float(position["max_fav"]), (entry - low) / entry)
                position["max_adv"] = max(float(position["max_adv"]), (high - entry) / entry)
            outcome = _exit_on_bar(side, open_price, high, low, float(position["stop"]), float(position["target"]))
            exit_reason: str | None = None
            exit_price: float | None = None
            if outcome is not None:
                exit_reason, exit_price = outcome
            elif index - int(position["entry_index"]) + 1 >= max_bars:
                exit_reason, exit_price = "time_limit", close
            else:
                opposite = by_index.get(index)
                if opposite is not None and opposite.side != side:
                    if index + 1 < len(rows):
                        # A structural reversal is known at this close; exit at the next open.
                        exit_reason, exit_price = "structural_reversal", rows[index + 1][1]
                    else:
                        exit_reason, exit_price = "data_end_after_reversal", close
            if exit_reason is not None and exit_price is not None:
                exit_index = index + 1 if exit_reason == "structural_reversal" and index + 1 < len(rows) else index
                qty = float(position["qty"])
                entry_fee_rate = MAKER_FEE if side == "long" else TAKER_FEE
                exit_fee_rate = TAKER_FEE
                gross = (exit_price - entry) * qty * (1 if side == "long" else -1)
                fees = (entry * entry_fee_rate + exit_price * exit_fee_rate) * qty
                net = gross - fees
                risk = abs(entry - float(position["stop"])) * qty
                trades.append(
                    {
                        **position,
                        "exit_index": exit_index,
                        "exit_ts": rows[exit_index][0],
                        "exit": exit_price,
                        "exit_reason": exit_reason,
                        "bars_held": index - int(position["entry_index"]) + 1,
                        "gross_pnl_usdt": gross,
                        "fees_usdt": fees,
                        "net_pnl_usdt": net,
                        "net_r": net / risk if risk else 0.0,
                        "gross_return_pct": (exit_price / entry - 1) * (1 if side == "long" else -1) * 100,
                        "success": exit_reason == "target_3pct",
                    }
                )
                position = None
                if exit_reason == "structural_reversal" and index + 1 < len(rows):
                    pending = by_index.get(index)

        event = by_index.get(index)
        if event is not None:
            if position is None and pending is None:
                pending = event
            elif position is not None and event.side != position["side"]:
                pending = event

    if position is not None:
        ts, _, _, _, close = rows[-1]
        side = str(position["side"])
        entry = float(position["entry"])
        qty = float(position["qty"])
        exit_fee_rate = TAKER_FEE
        entry_fee_rate = MAKER_FEE if side == "long" else TAKER_FEE
        gross = (close - entry) * qty * (1 if side == "long" else -1)
        fees = (entry * entry_fee_rate + close * exit_fee_rate) * qty
        risk = abs(entry - float(position["stop"])) * qty
        trades.append(
            {
                **position,
                "exit_index": len(rows) - 1,
                "exit_ts": ts,
                "exit": close,
                "exit_reason": "data_end",
                "bars_held": len(rows) - int(position["entry_index"]),
                "gross_pnl_usdt": gross,
                "fees_usdt": fees,
                "net_pnl_usdt": gross - fees,
                "net_r": (gross - fees) / risk if risk else 0.0,
                "gross_return_pct": (close / entry - 1) * (1 if side == "long" else -1) * 100,
                "success": False,
            }
        )
    return trades


def summarize(trades: list[dict[str, object]]) -> dict[str, object]:
    count = len(trades)
    winners = [t for t in trades if bool(t["success"])]
    gains = sum(max(0.0, float(t["net_pnl_usdt"])) for t in trades)
    losses = -sum(min(0.0, float(t["net_pnl_usdt"])) for t in trades)
    net = sum(float(t["net_pnl_usdt"]) for t in trades)
    reasons: dict[str, int] = {}
    for trade in trades:
        reason = str(trade["exit_reason"])
        reasons[reason] = reasons.get(reason, 0) + 1
    return {
        "trades": count,
        "target_hits": len(winners),
        "success_rate_pct": 100 * len(winners) / count if count else 0.0,
        "stop_or_reversal_pct": 100 * sum(v for k, v in reasons.items() if k.startswith("atr_stop") or k == "structural_reversal") / count if count else 0.0,
        "timeouts": reasons.get("time_limit", 0),
        "net_pnl_usdt": net,
        "expectancy_r": sum(float(t["net_r"]) for t in trades) / count if count else 0.0,
        "profit_factor": gains / losses if losses else (float("inf") if gains else 0.0),
        "avg_hold_bars": sum(int(t["bars_held"]) for t in trades) / count if count else 0.0,
        "reasons": reasons,
    }


def _fmt(value: object, digits: int = 2) -> str:
    try:
        return f"{float(value):,.{digits}f}"
    except (TypeError, ValueError):
        return str(value)


def write_csv(path: Path, rows: list[dict[str, object]]) -> None:
    if not rows:
        path.write_text("", encoding="utf-8-sig")
        return
    with path.open("w", newline="", encoding="utf-8-sig") as handle:
        fields = list(dict.fromkeys(key for row in rows for key in row))
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def render_report(
    path: Path,
    main_summary: list[dict[str, object]],
    asset_summary: list[dict[str, object]],
    horizon_summary: list[dict[str, object]],
    sweep_summary: list[dict[str, object]],
    data_summary: list[dict[str, object]],
    trade_count: int,
) -> None:
    def table(rows: list[dict[str, object]], columns: list[tuple[str, str]], *, percent: set[str] = set()) -> str:
        heads = "".join(f"<th>{html.escape(label)}</th>" for _, label in columns)
        body = []
        for row in rows:
            cells = []
            for key, _ in columns:
                value = row.get(key, "")
                digits = 1 if key in percent else 2
                if isinstance(value, (int, float)):
                    rendered = _fmt(value, digits)
                    if key in percent:
                        rendered += "%"
                else:
                    rendered = html.escape(str(value))
                cells.append(f"<td>{rendered}</td>")
            body.append("<tr>" + "".join(cells) + "</tr>")
        return f"<div class='table-wrap'><table><thead><tr>{heads}</tr></thead><tbody>{''.join(body)}</tbody></table></div>"

    main_html = table([row for row in main_summary if not row.get("side")], [("bar", "周期"), ("trades", "笔数"), ("target_hits", "达到3%"), ("success_rate_pct", "成功率"), ("net_pnl_usdt", "净收益(U)"), ("expectancy_r", "期望(R/笔)"), ("profit_factor", "盈利因子"), ("avg_hold_bars", "平均持仓K数")], percent={"success_rate_pct"})
    asset_html = table(asset_summary, [("bar", "周期"), ("inst_id", "合约"), ("trades", "笔数"), ("target_hits", "达到3%"), ("success_rate_pct", "成功率"), ("net_pnl_usdt", "净收益(U)"), ("expectancy_r", "期望(R/笔)")], percent={"success_rate_pct"})
    horizon_html = table(horizon_summary, [("bar", "周期"), ("horizon_days", "时限(日)"), ("horizon_bars", "对应K数"), ("trades", "笔数"), ("target_hits", "达到3%"), ("success_rate_pct", "成功率"), ("expectancy_r", "期望(R/笔)"), ("net_pnl_usdt", "净收益(U)")], percent={"success_rate_pct"})
    sweep_html = table(sweep_summary, [("pivot_bars", "摆动确认(左右K)"), ("atr_multiplier", "ATR缓冲"), ("bar", "周期"), ("trades", "笔数"), ("success_rate_pct", "成功率"), ("expectancy_r", "期望(R/笔)"), ("net_pnl_usdt", "净收益(U)")], percent={"success_rate_pct"})
    data_html = table(data_summary, [("bar", "周期"), ("inst_id", "合约"), ("bars", "K线数"), ("start", "起始(上海)"), ("end", "结束(上海)"), ("gaps", "缺口数")])
    generated = datetime.now(timezone.utc).astimezone(SHANGHAI_TZ).strftime("%Y-%m-%d %H:%M +08:00")
    path.write_text(f"""<!doctype html><html lang='zh-CN'><head><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'>
<title>结构突破 + 1 ATR 回测</title><style>
:root{{--bg:#0b1220;--panel:#111b2e;--line:#26354d;--text:#e6edf7;--muted:#9aabc3;--green:#34d399;--amber:#fbbf24;--blue:#38bdf8}}
*{{box-sizing:border-box}}body{{margin:0;background:var(--bg);color:var(--text);font:15px/1.65 Segoe UI,Microsoft YaHei,sans-serif}}main{{max-width:1200px;margin:auto;padding:32px 22px 56px}}h1,h2{{line-height:1.25}}h1{{font-size:30px;margin:0 0 8px}}h2{{font-size:21px;margin:30px 0 12px}}p,.muted{{color:var(--muted)}}.lead{{font-size:17px;margin:0 0 24px}}.card{{background:var(--panel);border:1px solid var(--line);border-radius:14px;padding:18px 20px;margin:14px 0}}.callout{{border-left:4px solid var(--amber)}}.kpis{{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:12px}}.kpi{{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:16px}}.kpi b{{display:block;font-size:22px;color:var(--green)}}.kpi span{{color:var(--muted);font-size:13px}}.table-wrap{{overflow-x:auto;border:1px solid var(--line);border-radius:10px;margin:10px 0}}table{{border-collapse:collapse;width:100%;min-width:680px;background:var(--panel)}}th,td{{padding:9px 12px;border-bottom:1px solid var(--line);text-align:right;white-space:nowrap}}th{{background:#17243a;color:#c7d6eb;font-weight:600}}th:first-child,td:first-child{{text-align:left}}tr:last-child td{{border-bottom:0}}code{{color:#7dd3fc}}li{{margin:7px 0}}.small{{font-size:13px;color:var(--muted)}}a{{color:var(--blue)}}
</style></head><body><main><h1>结构突破 + 1 ATR 回测</h1><p class='lead'>1H、4H、日线 · BTC/ETH/SOL/DOGE/BNB/OKB USDT 永续 · 固定风险 100U/笔 · 数据截至数据库最新已确认K线</p>
<div class='kpis'><div class='kpi'><b>{trade_count:,}</b><span>主口径交易笔数</span></div><div class='kpi'><b>{len(ASSETS)} 个</b><span>USDT 永续品种</span></div><div class='kpi'><b>3%</b><span>有利方向目标</span></div><div class='kpi'><b>1.0 ATR</b><span>结构点外止损缓冲</span></div></div>
<section class='card callout'><b>口径先说明</b><p>“最近一波”按左右各{PIVOT_BARS}根K线确认的摆动高低点定义；收盘突破最近摆动高点转多，收盘跌破最近摆动低点转空。入场用信号后下一根K线开盘。多单达到入场价+3%成功，空单达到−3%成功；保护止损放在对应摆动低点下方/高点上方{ATR_MULTIPLIER} ATR。先触发目标算成功；触发结构反向信号、ATR止损或时间上限，算未成功。结构反向信号在收盘确认，下一根开盘退出。若单根K线同时触及止盈和止损，按止损先发生处理；超过持有上限则按收盘退出并计未成功。</p><p>主统计的最长持有期为30个自然日：1H=720根、4H=180根、1D=30根。另比较7/14/30/60天。结构反向信号会在ATR止损之前退出，因此1 ATR主要作为越过摆动点后的止损缓冲，未必每笔都会用到。</p></section>
<h2>周期汇总（主口径：最多30天）</h2>{main_html}
<h2>多空拆分</h2>{table([r for r in main_summary if r.get('side')], [("bar","周期"),("side","方向"),("trades","笔数"),("target_hits","达到3%"),("success_rate_pct","成功率"),("net_pnl_usdt","净收益(U)"),("expectancy_r","期望(R/笔)")],percent={"success_rate_pct"})}
<h2>品种拆分</h2>{asset_html}
<h2>最长持仓期敏感性</h2>{horizon_html}
<h2>结构参数敏感性</h2><p>固定30天上限、3%目标，改变摆动点确认宽度和ATR缓冲；用于判断结果是否只依赖一个参数点，不把收益最高的组合直接当成最终参数。</p>{sweep_html}
<h2>样本覆盖与行情连续性</h2>{data_html}
<h2>可操作的优化方向</h2><div class='card'><ol><li><b>先看参数稳定区间。</b>若左右确认宽度1、2、3根都接近，而不是只有某个点明显更好，结构定义更可信；重点对照敏感性表的成功率、期望R和样本数。</li><li><b>分别评估多空。</b>如果一侧明显拖累合计，可考虑先单边运行或给两侧不同过滤条件；不要仅看混合胜率。</li><li><b>比较收盘确认与影线突破。</b>本次采用收盘突破以减少假破位。影线突破更早，但噪声和同根先后不明会更多；建议只作为后续对照，不混入本次主结果。</li><li><b>目标可考虑波动率归一化。</b>固定3%对不同周期和品种对应的风险收益差异很大。可以后续比较固定3%与1.5/2/3 ATR目标，并保持同一入场和风险止损口径。</li><li><b>把手续费纳入解读。</b>100U按初始止损距离定仓；多单按Maker开、Taker平，空单双边Taker；费率采用项目通用默认值。滑点按现有回测缺省0处理，所以高换手结果可能偏乐观。</li><li><b>避免参数过拟合。</b>任何看起来更好的参数需在时间外样本复核，并逐品种报告；不要直接用全历史挑出的最优组部署。</li></ol></div>
<h2>局限与复核文件</h2><div class='card'><ul><li>这回测验证的是目前实验版的“左右各2根确认、收盘破位”规则，不是已解密或精确还原的文华原指标。</li><li>1 ATR使用项目 Wilder ATR(14)；以入场信号K线收盘时ATR定止损，止损价在摆动点之外加/减1 ATR。</li><li>费用按项目通用合约费率：Maker 0.015%、Taker 0.036%；多单按Maker开仓/Taker平仓，空单双边Taker。滑点采用当前回测默认值0；资金费未计入。</li><li>信号标记可能在实时未收盘K线上变化；本回测只读数据库中<code>confirmed=1</code>的K线。</li><li>六个品种各自按100U风险独立折算，不加共享资金池限制；跨品种净收益是独立策略结果相加，不代表账户可同时承受的组合曲线。</li><li>交易详单：<code>trades.csv</code>；周期、方向、品种及参数汇总：<code>summary.csv</code>。</li></ul><p class='small'>生成时间：{html.escape(generated)} · 数据库：{html.escape(str(DB_PATH))}</p></div></main></body></html>""", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output-dir", type=Path, default=ROOT / "reports" / "swing_breakout_atr_20261119")
    args = parser.parse_args()
    out_dir = args.output_dir
    out_dir.mkdir(parents=True, exist_ok=True)

    cache: dict[tuple[str, str], list[tuple[int, float, float, float, float]]] = {}
    data_summary: list[dict[str, object]] = []
    all_trades: list[dict[str, object]] = []
    main_summary: list[dict[str, object]] = []
    asset_summary: list[dict[str, object]] = []
    horizon_summary: list[dict[str, object]] = []

    for bar, (step_ms, bars_per_day) in PERIODS.items():
        period_trades: list[dict[str, object]] = []
        horizon_groups = {horizon: [] for horizon in HORIZONS_DAYS}
        for asset in ASSETS:
            inst_id = f"{asset}-USDT-SWAP"
            rows = load_rows(DB_PATH, inst_id, bar)
            cache[(inst_id, bar)] = rows
            if not rows:
                continue
            gaps = sum(1 for a, b in zip(rows, rows[1:]) if b[0] - a[0] != step_ms)
            data_summary.append({
                "bar": bar, "inst_id": inst_id, "bars": len(rows),
                "start": datetime.fromtimestamp(rows[0][0] / 1000, timezone.utc).astimezone(SHANGHAI_TZ).strftime("%Y-%m-%d"),
                "end": datetime.fromtimestamp(rows[-1][0] / 1000, timezone.utc).astimezone(SHANGHAI_TZ).strftime("%Y-%m-%d"),
                "gaps": gaps,
            })
            events = build_events(rows)
            trades = run_backtest(inst_id, bar, rows, events, horizon_days=30)
            all_trades.extend(trades)
            period_trades.extend(trades)
            item = {"bar": bar, "inst_id": inst_id, **summarize(trades)}
            asset_summary.append(item)
            for horizon in HORIZONS_DAYS:
                horizon_trades = run_backtest(inst_id, bar, rows, events, horizon_days=horizon)
                horizon_groups[horizon].extend(horizon_trades)

        for horizon, horizon_trades in horizon_groups.items():
            horizon_summary.append({
                "bar": bar, "horizon_days": horizon,
                "horizon_bars": horizon * bars_per_day, **summarize(horizon_trades),
            })
        period_events = [t for t in period_trades]
        main_summary.append({"bar": bar, "side": "", **summarize(period_events)})
        for side in ("long", "short"):
            side_trades = [t for t in period_events if t["side"] == side]
            main_summary.append({"bar": bar, "side": side, **summarize(side_trades)})

    sweep_summary: list[dict[str, object]] = []
    for bar in PERIODS:
        for pivot_bars in (1, 2, 3):
            for multiplier in (0.5, 1.0, 1.5):
                trades: list[dict[str, object]] = []
                for asset in ASSETS:
                    inst_id = f"{asset}-USDT-SWAP"
                    rows = cache.get((inst_id, bar), [])
                    events = build_events(rows, pivot_bars=pivot_bars, atr_multiplier=multiplier)
                    trades.extend(run_backtest(inst_id, bar, rows, events, horizon_days=30))
                sweep_summary.append({"bar": bar, "pivot_bars": pivot_bars, "atr_multiplier": multiplier, **summarize(trades)})

    write_csv(out_dir / "trades.csv", all_trades)
    summary_csv = [{**row, "reasons": str(row.get("reasons", {}))} for row in main_summary]
    summary_csv += [{**row, "section": "asset", "reasons": str(row.get("reasons", {}))} for row in asset_summary]
    summary_csv += [{**row, "section": "horizon", "reasons": str(row.get("reasons", {}))} for row in horizon_summary]
    summary_csv += [{**row, "section": "sweep", "reasons": str(row.get("reasons", {}))} for row in sweep_summary]
    write_csv(out_dir / "summary.csv", summary_csv)
    write_csv(out_dir / "data_coverage.csv", data_summary)
    render_report(out_dir / "report.html", main_summary, asset_summary, horizon_summary, sweep_summary, data_summary, len(all_trades))
    print(f"report={out_dir / 'report.html'}")
    print(f"trades={len(all_trades)}")
    for row in main_summary:
        if not row.get("side"):
            print(row["bar"], row["trades"], f"success={row['success_rate_pct']:.1f}%", f"net={row['net_pnl_usdt']:.1f}U", f"exp={row['expectancy_r']:.3f}R")


if __name__ == "__main__":
    main()
