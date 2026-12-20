"""Run with python -m scripts.xzzb_weekly. Read-only signals, no order API."""
import argparse
import json
import os
import sqlite3
import sys
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

from okx_quant.app_paths import default_data_root, project_root
from okx_quant.candle_cache import merge_candles
from okx_quant.candle_continuity import bar_step_ms
from okx_quant.models import Candle
from okx_quant.okx_client import OkxRestClient
from okx_quant.strategies.xzzb_weekly import PRESETS, replay

TZ = timezone(timedelta(hours=8))
REPORTS = project_root() / "reports"
SIDE = {1: "多", -1: "空", 0: "空仓"}
COLOR = {1: "红", -1: "绿"}


def stamp(day):
    return int(datetime.combine(day, datetime.min.time(), TZ).timestamp() * 1000)


def fmt(ts):
    return datetime.fromtimestamp(ts / 1000, TZ).strftime("%Y-%m-%d %H:%M")


def local(symbol, bar):
    inst = f"{symbol}-USDT-SWAP"
    if symbol in ("XAU", "NVDA"):
        path = REPORTS / "sar_reversal_research" / f"{inst}_{bar}.json"
        raw = json.loads(path.read_text(encoding="utf-8-sig"))
        rows = [r for r in raw if str(r[8]) == "1"]
        if symbol == "XAU" and bar == "4H":
            prefix = REPORTS / "xzzb_b_signal" / "XAU_4H_prefix.json"
            rows.extend(json.loads(prefix.read_text(encoding="utf-8")))
    else:
        root = Path(os.getenv("QQOKX_DATA_DIR") or default_data_root())
        path = (root / "cache" / "candle_store.db").resolve()
        db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
        try:
            rows = db.execute("SELECT ts,open,high,low,close,volume FROM candles "
                              "WHERE inst_id=? AND bar=? AND confirmed=1 ORDER BY ts",
                              (inst, bar)).fetchall()
        finally:
            db.close()
    data = merge_candles([Candle(int(r[0]), *map(Decimal, r[1:6]), True) for r in rows])
    if not data:
        raise ValueError(f"缺少 {bar} 本地历史")
    return data


def refresh(client, symbol, bar, rows, now):
    step = bar_step_ms(bar)
    if rows[-1].ts + step > now:
        raise ValueError(f"{bar} 缓存时间超前，请核对系统时间")
    if rows[-1].ts + 2 * step > now:
        return rows
    inst = f"{symbol}-USDT-SWAP"
    before = now
    added = []
    while before > rows[-1].ts + step:
        page = client.get_candles_history_before(inst, bar, before, 100)
        if not page or page[0].ts >= before:
            raise ValueError(f"{bar} 补查未完成")
        added.extend(c for c in page if c.confirmed and c.ts + step <= now)
        before = page[0].ts
    updated = merge_candles(rows, added)
    if updated[-1].ts + 2 * step <= now or any(
        b.ts - a.ts != step for a, b in zip(updated, updated[1:])
    ):
        raise ValueError(f"{bar} 补查不连续或最新收盘尚未确认")
    return updated


def show(symbol, bar, period, risk, start, until, weekly, rows, detail):
    trades, pos, signal, mark = replay(weekly, rows, bar, period, risk, start, until)
    net = sum((t[3] for t in trades), Decimal(0))
    floating = pos.pnl(mark, closed=False) if pos else Decimal(0)
    held = pos.side if pos else 0
    if held == signal.target:
        action = "持" + SIDE[held] if held else "等待"
    else:
        action = "再".join(filter(None, ["平" + SIDE[held] if held else "",
                                         "开" + SIDE[signal.target] if signal.target else ""]))
    print(f"{symbol} {bar} ATR{period} | 截至 {fmt(signal.ts)} | 周{COLOR[signal.weekly]}({fmt(signal.week_end)}) "
          f"本级{COLOR[signal.local]} | {action} | 目标 {SIDE[signal.target]} {signal.size:.8f} {symbol}")
    print(f"  已平 {len(trades)} 笔 {net:+,.2f} U | 未平 {floating:+,.2f} U | 合计 {net+floating:+,.2f} U")
    if sum(w.ts < signal.week_end for w in weekly) < 250:
        print("  周线少于 250 根，EMA250 使用有限历史初始化")
    if signal.ts + bar_step_ms(bar) <= until:
        print("  本地缓存未覆盖截止时间，以上为最后可用收盘结果")
    if detail:
        for p, ts, price, pnl in trades:
            print(f"  {fmt(p.ts)} {SIDE[p.side]} {p.size:.8f} @ {p.price} → {fmt(ts)} @ {price} {pnl:+,.2f} U")
        if pos:
            print(f"  {fmt(pos.ts)} {SIDE[pos.side]} {pos.size:.8f} @ {pos.price} → 未平，估值 {mark}")


def main():
    parser = argparse.ArgumentParser(description="XZZB B 本地回放 / OKX 公共行情只读信号（不下单）")
    parser.add_argument("--symbol", type=str.upper, choices=PRESETS, nargs="+", default=list(PRESETS))
    parser.add_argument("--bar", choices=["4H", "1D"])
    parser.add_argument("--atr", type=int, choices=[10, 14, 20])
    parser.add_argument("--risk", default="100")
    parser.add_argument("--start", type=date.fromisoformat, default=date(2025, 1, 1))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--end", type=date.fromisoformat, help="回放截止日，含当日，默认 2026-12-19")
    mode.add_argument("--latest", action="store_true", help="从 OKX 公共行情补齐后查看一次")
    mode.add_argument("--watch", action="store_true", help="持续监看，按 Ctrl+C 结束")
    parser.add_argument("--detail", action="store_true", help="打印逐笔模拟交易")
    args = parser.parse_args()
    try:
        args.risk = Decimal(args.risk)
    except InvalidOperation:
        parser.error("--risk 必须为正数")
    if not args.risk.is_finite() or args.risk <= 0:
        parser.error("--risk 必须为正数")
    client = OkxRestClient() if args.latest or args.watch else None
    history, shown = {}, {}
    print(f"XZZB B | {'公共行情监看' if client else '本地历史回放'} | 北京时间 | 仅模拟，不下单 | 基准 {args.risk} U，无止损")
    while True:
        now = int(time.time() * 1000)
        until = now if client else min(now, stamp((args.end or date(2026, 12, 19)) + timedelta(days=1)))
        failures = 0
        for symbol in dict.fromkeys(args.symbol):
            default_bar, default_atr = PRESETS[symbol]
            bar, period = args.bar or default_bar, args.atr or default_atr
            if shown.get(symbol, 0) > now:
                continue
            try:
                for frame in ("1W", bar):
                    key = (symbol, frame)
                    if key not in history:
                        history[key] = local(*key)
                    if client:
                        history[key] = refresh(client, *key, history[key], now)
                rows = history[symbol, bar]
                show(symbol, bar, period, args.risk, stamp(args.start), until,
                     history[symbol, "1W"], rows, args.detail)
                shown[symbol] = rows[-1].ts + 2 * bar_step_ms(bar)
            except (ValueError, OSError, RuntimeError, sqlite3.Error, InvalidOperation, IndexError) as exc:
                print(f"{symbol} 暂停输出信号 | {exc}", file=sys.stderr)
                failures += 1
        if not args.watch:
            return int(bool(failures))
        sys.stdout.flush()
        time.sleep(60)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("监看已结束")
