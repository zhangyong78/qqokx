"""从项目根目录运行 python -m scripts.run_sar_ef，默认离线回放。"""
from __future__ import annotations

import argparse
import json
import sqlite3
import time
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

from okx_quant.candle_continuity import bar_step_ms
from okx_quant.app_paths import cache_dir_path
from okx_quant.models import Candle
from okx_quant.okx_client import OkxRestClient
from okx_quant.strategies.sar_ef import PRESETS, simulate, validate

ROOT = Path(__file__).resolve().parents[1] / "reports" / "sar_reversal_research"
TZ = timezone(timedelta(hours=8))
START = int(datetime(2025, 5, 1, tzinfo=TZ).timestamp() * 1000)
END = int(datetime(2026, 12, 20, tzinfo=TZ).timestamp() * 1000)


def stamp(ts):
    return datetime.fromtimestamp(ts / 1000, TZ).strftime("%Y-%m-%d %H:%M")


def archive(symbol, bar, end=END):
    path = ROOT / f"{symbol}-USDT-SWAP_{bar}.json"
    if not path.exists():
        db = (cache_dir_path() / "candle_store.db").resolve()
        if not db.is_file():
            raise ValueError(f"{symbol} {bar} 本地无历史K线")
        with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
            records = conn.execute(
                "SELECT ts,open,high,low,close,volume FROM candles "
                "WHERE inst_id=? AND bar=? AND confirmed=1 AND ts<=? ORDER BY ts",
                (f"{symbol}-USDT-SWAP", bar, end - bar_step_ms(bar)),
            ).fetchall()
        if not records:
            raise ValueError(f"{symbol} {bar} 本地无历史K线")
        return [Candle(ts, *map(Decimal, prices), True) for ts, *prices in records]
    rows = [Candle(int(r[0]), *map(Decimal, r[1:6]), True)
            for r in json.loads(path.read_text(encoding="utf-8-sig"))
            if r[8] == "1" and int(r[0]) + bar_step_ms(bar) <= end]
    return sorted(rows, key=lambda c: c.ts)


def update(client, symbol, bar, previous, now):
    """由公共最新页向前分页至本地末根，缺口或过期则不发布。"""
    inst = symbol + "-USDT-SWAP"
    step = bar_step_ms(bar)
    last = previous[-1].ts
    page = client.get_candles(inst, bar, limit=300)
    fresh = {}
    while page:
        fresh.update((c.ts, c) for c in page if c.ts <= now)
        oldest = min(c.ts for c in page)
        if oldest <= last:
            break
        page = client.get_candles_history_before(inst, bar, oldest, limit=100)
        if page and min(c.ts for c in page) >= oldest:
            raise ValueError(f"{inst} {bar} 分页未推进")
    if last not in fresh:
        raise ValueError(f"{inst} {bar} 无法衔接本地数据")
    rows = previous[:-1] + [fresh[t] for t in sorted(fresh) if t >= last]
    validate(rows, bar)
    if rows[-1].ts + step <= now or rows[-1].confirmed:
        raise ValueError(f"{inst} {bar} 最新行情尚未就绪")
    return rows


def describe(plan, data, legacy):
    rows = data[plan.bar]
    start = START if plan.symbol in ("XAU", "NVDA", "SOXL") else int(datetime(2026, 1, 1, tzinfo=TZ).timestamp()*1000)
    result = simulate(plan, rows, data.get(plan.higher, []), start, legacy=legacy)
    trades = result["trades"]
    lines = [f"{plan.symbol} {plan.bar} {plan.version} ATR{plan.period} 参考风险 {plan.risk} U"
             f" | 截至 {stamp(rows[-1].ts + (bar_step_ms(plan.bar) if rows[-1].confirmed else 0))}"]
    for d, name in [(1, "多"), (-1, "空")]:
        group = [r for r in trades if r["side"] == d]
        lines.append(f"{name} {len(group)} 笔 {sum(r['pnl'] for r in group):+.2f} U")
    lines.append(f"已平仓净收益 {result['net']:+.2f} U | 已实现最大回撤 {result['drawdown']:.2f} U")
    if trades:
        lines.append(f"最差单笔 {min(r['pnl'] for r in trades):+.2f} U")
    event = result["last_event"]
    if event:
        action = "平旧仓，" if event["closed"] else ""
        action += ("开多" if event["side"] == 1 else "开空") if event["opened"] else "过滤后空仓"
        lines.append(f"最近模拟动作 {stamp(event['ts'])} {action}")
    h = result["holding"]
    lines.append(f"模拟持仓 {stamp(h['ts'])} {'多' if h['side'] == 1 else '空'}"
                 f" {h['qty']:.6f} 标的单位 @ {h['entry']:.6f}" if h else "模拟空仓")
    if result["pending"]:
        p = result["pending"]
        lines.append("末根翻转，尚无下一根开盘价，未成交。"
                     + ("先平仓。" if p["close_existing"] else "")
                     + {1: "拟开多", -1: "拟开空", 0: "不开仓"}[p["side"]])
    return " | ".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--symbol", choices=list(PRESETS))
    parser.add_argument("--bar", choices=["1H", "4H", "1D", "1W"])
    parser.add_argument("--version", choices=["E", "F"])
    parser.add_argument("--atr", type=int, choices=[10, 15, 20])
    parser.add_argument("--risk", default="100", help="每笔参考风险金，单位 U")
    parser.add_argument("--legacy", action="store_true", help="复核旧费用口径，双边 Taker、零滑点")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--latest", action="store_true", help="读取 OKX 公开行情，模拟到最近收盘")
    mode.add_argument("--watch", action="store_true", help="持续更新模拟仓位，Ctrl+C 停止")
    args = parser.parse_args()
    try:
        selected = [p for p in PRESETS.values() if not args.symbol or p.symbol == args.symbol]
        plans = [replace(p, risk=Decimal(args.risk), bar=args.bar or p.bar,
                         version=args.version or p.version, period=args.atr or p.period)
                 for p in selected]
    except InvalidOperation:
        parser.error("风险金必须是有限正数")
    except ValueError as exc:
        parser.error(str(exc))
    client = OkxRestClient() if args.latest or args.watch else None
    for preset in selected:
        print(f"选择 {preset.symbol}，自动载入 {preset.bar} / {preset.version} / ATR{preset.period}", flush=True)
    print("仅模拟，不下单。北京时间。ATR 只用于定仓，单笔可能亏损超过参考风险金。"
          + ("旧口径，零滑点。" if args.legacy else "项目费用，开平各 0.03% 滑点。"), flush=True)
    cache = {}
    seen = {}
    while True:
        now = int(time.time() * 1000)
        failed = False
        for plan in plans:
            try:
                data = {}
                for bar in filter(None, (plan.bar, plan.higher)):
                    rows = cache.get((plan.symbol, bar)) or archive(plan.symbol, bar)
                    data[bar] = update(client, plan.symbol, bar, rows, now) if client else rows
                marker = tuple((r[-1].ts, r[-1].confirmed) for r in data.values())
                if seen.get(plan.symbol) != marker:
                    print(describe(plan, data, args.legacy), flush=True)
                    seen[plan.symbol] = marker
                for bar, rows in data.items():
                    cache[plan.symbol, bar] = rows
            except (ValueError, RuntimeError, OSError, ArithmeticError, IndexError) as exc:
                print(f"{plan.symbol} 暂停更新，未生成新信号。{exc}", flush=True)
                seen.pop(plan.symbol, None)
                failed = True
        if not args.watch:
            return int(failed)
        time.sleep(60)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        print("已停止模拟。")
