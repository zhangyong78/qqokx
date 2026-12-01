"""EMA233 proximity reversal short backtest for multiple OKX perpetual swaps.

The implementation intentionally keeps the rules explicit because the phrase
"EMA233 双线反转" does not identify a second moving-average period.  It tests
the stated short-side rule around a single EMA233 and records the exact
assumptions in the generated report.
"""

from __future__ import annotations

import argparse
import html
import json
import math
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from okx_quant.okx_client import OkxRestClient


ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUTPUT = ROOT / "reports" / "ema233_dual_reversal_1h_20261129"


@dataclass(frozen=True)
class Config:
    symbols: tuple[str, ...] = (
        "BTC-USDT-SWAP",
        "ETH-USDT-SWAP",
        "SOL-USDT-SWAP",
        "DOGE-USDT-SWAP",
        "BNB-USDT-SWAP",
    )
    bar: str = "1H"
    ema_period: int = 233
    proximity_u: float = 100.0
    take_profit_r: float = 1.5
    initial_capital_u: float = 10_000.0
    fixed_risk_u: float = 100.0
    taker_fee_rate: float = 0.00036
    slippage_rate: float = 0.0003


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run EMA233 reversal-short backtest.")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument(
        "--symbols",
        nargs="+",
        default=list(Config().symbols),
        help="OKX perpetual instrument IDs.",
    )
    parser.add_argument(
        "--start-utc",
        default="2024-11-29T00:00:00Z",
        help="Inclusive UTC start. Defaults to the latest two full years for a timely, reproducible run.",
    )
    parser.add_argument(
        "--end-utc",
        default="2026-11-29T03:00:00Z",
        help="Inclusive UTC end, capped at the last completed 1H bar when run.",
    )
    return parser.parse_args()


def candles_to_frame(candles: list[object]) -> pd.DataFrame:
    rows = [
        {
            "timestamp": pd.to_datetime(int(candle.ts), unit="ms", utc=True),
            "open": float(candle.open),
            "high": float(candle.high),
            "low": float(candle.low),
            "close": float(candle.close),
            "volume": float(candle.volume),
            "confirmed": bool(candle.confirmed),
        }
        for candle in candles
    ]
    frame = pd.DataFrame(rows)
    if frame.empty:
        raise RuntimeError("未取得任何K线")
    return frame.sort_values("timestamp").drop_duplicates("timestamp").reset_index(drop=True)


def fetch_range_with_page_retry(
    client: OkxRestClient,
    symbol: str,
    config: Config,
    *,
    start_ts: int,
    end_ts: int,
    max_attempts: int = 5,
) -> list[object]:
    """Fetch only the requested window plus EMA warm-up, retrying an individual page.

    Public market endpoints occasionally close a TLS connection mid-run.  Retrying
    the failed page, rather than restarting a multi-year symbol request, preserves
    the result while keeping the research job resilient.
    """
    bar_ms = 60 * 60 * 1000
    warmup_start_ts = start_ts - config.ema_period * bar_ms
    after = str(end_ts + 1)
    collected: dict[int, object] = {}
    page_number = 0
    while True:
        last_error: Exception | None = None
        batch: list[object] | None = None
        for attempt in range(1, max_attempts + 1):
            try:
                batch = client._fetch_history_candles_page(symbol, config.bar, limit=300, after=after)
                break
            except Exception as exc:  # network errors are transient public-API failures
                last_error = exc
                delay = min(2 ** (attempt - 1), 8)
                print(
                    f"{symbol} 第{page_number + 1}页请求失败（第{attempt}/{max_attempts}次）：{exc}；{delay}s后重试",
                    flush=True,
                )
                time.sleep(delay)
        if batch is None:
            raise RuntimeError(f"{symbol} 第{page_number + 1}页连续失败") from last_error
        if not batch:
            break
        page_number += 1
        for candle in batch:
            if warmup_start_ts <= int(candle.ts) <= end_ts:
                collected[int(candle.ts)] = candle
        oldest_ts = int(batch[0].ts)
        if oldest_ts <= warmup_start_ts or len(batch) < 300:
            break
        after = str(oldest_ts)
    if not collected:
        raise RuntimeError(f"{symbol} 没有落在请求区间内的K线")
    return [collected[ts] for ts in sorted(collected)]


def add_signals(frame: pd.DataFrame, config: Config) -> pd.DataFrame:
    out = frame.copy()
    out["ema233"] = out["close"].ewm(
        span=config.ema_period,
        adjust=False,
        min_periods=config.ema_period,
    ).mean()
    out["is_bear"] = out["close"] < out["open"]
    out["touched_or_broke_ema"] = out["high"] >= out["ema233"]
    out["near_ema"] = (out["high"] - out["ema233"]).abs() <= config.proximity_u
    out["signal"] = (
        out["confirmed"]
        & out["is_bear"]
        & (out["touched_or_broke_ema"] | out["near_ema"])
        & out["ema233"].notna()
    )
    return out


def simulate_symbol(frame: pd.DataFrame, symbol: str, config: Config) -> pd.DataFrame:
    """One open position per symbol; bar ties are conservatively resolved as stop first."""
    trades: list[dict[str, object]] = []
    index = 1
    final_index = len(frame) - 1

    while index < final_index:
        signal_index = index
        if not bool(frame.at[signal_index, "signal"]):
            index += 1
            continue

        entry_index = signal_index + 1
        previous_high = float(frame.at[signal_index - 1, "high"])
        entry_open = float(frame.at[entry_index, "open"])
        entry_price = entry_open * (1.0 - config.slippage_rate)
        stop_price = previous_high
        if stop_price <= entry_price:
            index += 1
            continue

        risk_per_unit = stop_price - entry_price
        size = config.fixed_risk_u / risk_per_unit
        target_price = entry_price - config.take_profit_r * risk_per_unit
        if not (size > 0 and target_price > 0 and math.isfinite(size)):
            index += 1
            continue

        exit_index = final_index
        exit_reason = "end_of_data"
        exit_fill = float(frame.at[final_index, "close"]) * (1.0 + config.slippage_rate)
        for candidate in range(entry_index, len(frame)):
            high = float(frame.at[candidate, "high"])
            low = float(frame.at[candidate, "low"])
            # With 1H OHLC we cannot know intrabar order.  Stop first prevents
            # overstating performance where both the stop and target were touched.
            if high >= stop_price:
                exit_index = candidate
                exit_reason = "stop_loss"
                exit_fill = stop_price * (1.0 + config.slippage_rate)
                break
            if low <= target_price:
                exit_index = candidate
                exit_reason = "take_profit_1.5R"
                exit_fill = target_price * (1.0 + config.slippage_rate)
                break

        entry_fee = entry_price * size * config.taker_fee_rate
        exit_fee = exit_fill * size * config.taker_fee_rate
        gross_pnl = (entry_price - exit_fill) * size
        pnl_u = gross_pnl - entry_fee - exit_fee
        pnl_pct = pnl_u / config.initial_capital_u * 100.0
        trades.append(
            {
                "symbol": symbol,
                "asset": symbol.split("-")[0],
                "side": "short",
                "signal_time_utc": frame.at[signal_index, "timestamp"],
                "entry_time_utc": frame.at[entry_index, "timestamp"],
                "exit_time_utc": frame.at[exit_index, "timestamp"],
                "entry_price": entry_price,
                "stop_price": stop_price,
                "take_profit_price": target_price,
                "exit_price": exit_fill,
                "position_size": size,
                "gross_pnl_u": gross_pnl,
                "entry_fee_u": entry_fee,
                "exit_fee_u": exit_fee,
                "total_fee_u": entry_fee + exit_fee,
                "pnl_u": pnl_u,
                "pnl_pct_on_10000u": pnl_pct,
                "r_multiple_net": pnl_u / config.fixed_risk_u,
                "exit_reason": exit_reason,
                "bars_held": exit_index - entry_index + 1,
            }
        )
        index = exit_index + 1

    return pd.DataFrame(trades)


def period_matrix(trades: pd.DataFrame, value_column: str) -> pd.DataFrame:
    assets = ["BTC", "ETH", "SOL", "DOGE", "BNB"]
    if trades.empty:
        return pd.DataFrame(columns=assets)
    out = trades.copy()
    out["month"] = pd.to_datetime(out["exit_time_utc"], utc=True).dt.strftime("%Y-%m")
    return (
        out.pivot_table(index="month", columns="asset", values=value_column, aggfunc="sum", fill_value=0.0)
        .reindex(columns=assets, fill_value=0.0)
        .sort_index()
    )


def make_summary(trades: pd.DataFrame, coverage: list[dict[str, object]], config: Config) -> pd.DataFrame:
    assets = ["BTC", "ETH", "SOL", "DOGE", "BNB"]
    records: list[dict[str, object]] = []
    for asset in assets:
        subset = trades[trades["asset"] == asset] if not trades.empty else pd.DataFrame()
        pnl = float(subset["pnl_u"].sum()) if not subset.empty else 0.0
        wins = int((subset["pnl_u"] > 0).sum()) if not subset.empty else 0
        count = int(len(subset))
        gross_wins = float(subset.loc[subset["pnl_u"] > 0, "pnl_u"].sum()) if count else 0.0
        gross_losses = float(-subset.loc[subset["pnl_u"] < 0, "pnl_u"].sum()) if count else 0.0
        coverage_item = next((item for item in coverage if item["asset"] == asset), {})
        records.append(
            {
                "asset": asset,
                "trades": count,
                "win_rate_pct": wins / count * 100 if count else 0.0,
                "net_pnl_u": pnl,
                "return_pct_on_10000u": pnl / config.initial_capital_u * 100,
                "profit_factor": gross_wins / gross_losses if gross_losses else math.nan,
                "fees_u": float(subset["total_fee_u"].sum()) if count else 0.0,
                "data_start_utc": coverage_item.get("start_utc", "—"),
                "data_end_utc": coverage_item.get("end_utc", "—"),
                "bars": coverage_item.get("bars", 0),
            }
        )
    result = pd.DataFrame(records)
    total_count = int(result["trades"].sum())
    all_pnl = float(result["net_pnl_u"].sum())
    result.loc[len(result)] = {
        "asset": "合计（各币种独立100U风险）",
        "trades": total_count,
        "win_rate_pct": float((trades["pnl_u"] > 0).mean() * 100) if total_count else 0.0,
        "net_pnl_u": all_pnl,
        "return_pct_on_10000u": all_pnl / config.initial_capital_u * 100,
        "profit_factor": math.nan,
        "fees_u": float(result["fees_u"].sum()),
        "data_start_utc": "见各币种",
        "data_end_utc": "见各币种",
        "bars": int(result.iloc[:-1]["bars"].sum()),
    }
    return result


def format_u(value: float) -> str:
    return f"{value:,.2f}"


def format_pct(value: float) -> str:
    return f"{value:.2f}%"


def html_table(frame: pd.DataFrame, value_formatter, caption: str, heatmap: bool = False) -> str:
    if frame.empty:
        return f"<h2>{html.escape(caption)}</h2><p>没有可显示的数据。</p>"
    values = frame.to_numpy(dtype=float)
    scale = float(max(abs(values.min()), abs(values.max()), 1.0))
    header = "".join(f"<th>{html.escape(str(column))}</th>" for column in frame.columns)
    rows: list[str] = []
    for index, row in frame.iterrows():
        cells = []
        for value in row:
            css = ""
            if heatmap:
                strength = min(abs(float(value)) / scale, 1.0)
                color = "rgba(16, 185, 129" if value >= 0 else "rgba(239, 68, 68"
                css = f' style="background:{color}, {0.12 + strength * 0.58:.2f});"'
            cells.append(f"<td{css}>{value_formatter(float(value))}</td>")
        rows.append(f"<tr><th>{html.escape(str(index))}</th>{''.join(cells)}</tr>")
    return f"<h2>{html.escape(caption)}</h2><div class=\"scroll\"><table><thead><tr><th>平仓月份（UTC）</th>{header}</tr></thead><tbody>{''.join(rows)}</tbody></table></div>"


def write_report(
    output_dir: Path,
    config: Config,
    summary: pd.DataFrame,
    pnl_matrix: pd.DataFrame,
    pct_matrix: pd.DataFrame,
    coverage: list[dict[str, object]],
) -> None:
    pnl_rows = "".join(
        f"<tr><td>{html.escape(str(row.asset))}</td><td>{int(row.trades)}</td>"
        f"<td class={'positive' if row.net_pnl_u >= 0 else 'negative'}>{format_u(float(row.net_pnl_u))}</td>"
        f"<td>{'—' if pd.isna(row.profit_factor) else f'{float(row.profit_factor):.2f}'}</td>"
        f"<td>{format_u(float(row.fees_u))}</td></tr>"
        for row in summary.itertuples(index=False)
    )
    return_rows = "".join(
        f"<tr><td>{html.escape(str(row.asset))}</td><td>{int(row.trades)}</td>"
        f"<td>{format_pct(float(row.win_rate_pct))}</td>"
        f"<td class={'positive' if row.return_pct_on_10000u >= 0 else 'negative'}>{format_pct(float(row.return_pct_on_10000u))}</td>"
        f"<td>{html.escape(str(row.data_start_utc))} → {html.escape(str(row.data_end_utc))}</td></tr>"
        for row in summary.itertuples(index=False)
    )
    coverage_rows = "".join(
        f"<tr><td>{item['asset']}</td><td>{item['bars']:,}</td><td>{item['start_utc']}</td><td>{item['end_utc']}</td></tr>"
        for item in coverage
    )
    report = f"""<!doctype html>
<html lang=\"zh-CN\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">
<title>EMA233 反转空单回测</title><style>
:root{{--bg:#f6f8fb;--card:#fff;--ink:#172033;--muted:#5c6b7a;--line:#dce4ed;--pos:#087f5b;--neg:#bc2d3d}}*{{box-sizing:border-box}}body{{margin:0;background:var(--bg);color:var(--ink);font:14px/1.55 "Segoe UI","Microsoft YaHei",sans-serif}}main{{max-width:1280px;margin:auto;padding:28px 18px}}section{{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:20px;margin:14px 0}}h1,h2{{margin:0 0 8px}}h1{{font-size:25px}}h2{{font-size:18px}}p,li{{color:var(--muted)}}table{{border-collapse:collapse;width:100%}}th,td{{padding:8px 10px;border-bottom:1px solid var(--line);text-align:right;white-space:nowrap}}th:first-child,td:first-child{{text-align:left}}thead th{{background:#eff4f8}}.scroll{{overflow-x:auto}}.positive{{color:var(--pos);font-weight:600}}.negative{{color:var(--neg);font-weight:600}}code{{background:#eef2f6;padding:2px 4px;border-radius:4px}}@media(max-width:720px){{main{{padding:12px}}section{{padding:14px}}}}
</style></head><body><main>
<section><h1>1小时 EMA233 反转空单回测</h1><p>标的：BTC、ETH、SOL、DOGE、BNB 永续合约。生成时间（UTC）：{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')}。</p></section>
<section><h2>已执行的规则</h2><ol><li>单条 EMA233：因为原始描述没有给出第二条均线周期，本报告不虚构第二条均线。</li><li>已收盘 1H K 线为阴线，且其最高价触及/突破 EMA233，或最高价与 EMA233 的绝对差不超过 {config.proximity_u:g}U，即产生空单信号。</li><li>信号后下一根 K 线开盘成交；成交价计入 {config.slippage_rate * 100:.03f}% 不利滑点。</li><li>止损为信号K线前一根K线的最高价；若该价不高于实际开仓价，则该信号无效。</li><li>固定止盈为 1.5R；1H K线内止损与止盈同根触发时，按止损优先的保守规则结算。</li><li>固定风险 {config.fixed_risk_u:g}U/笔、非复利、每币种独立统计；开仓和平仓各按 {config.taker_fee_rate * 100:.03f}% Taker 手续费。</li></ol></section>
<section><h2>净盈亏汇总（U）</h2><div class=\"scroll\"><table><thead><tr><th>币种</th><th>交易数</th><th>净盈亏 U</th><th>PF</th><th>手续费 U</th></tr></thead><tbody>{pnl_rows}</tbody></table></div></section>
<section><h2>收益百分率汇总（%）</h2><p>按每币种 10,000U 固定基准计算累计净收益率；每笔风险固定 100U，不复利。</p><div class=\"scroll\"><table><thead><tr><th>币种</th><th>交易数</th><th>胜率</th><th>累计收益率</th><th>数据范围 UTC</th></tr></thead><tbody>{return_rows}</tbody></table></div></section>
<section>{html_table(pnl_matrix, format_u, '月度净盈亏（U）', heatmap=False)}</section>
<section>{html_table(pct_matrix, format_pct, '月度收益率热力图（%）', heatmap=True)}<p>热力图按平仓月统计。绿色为正收益，红色为负收益，颜色深浅表示当月绝对收益率大小；收益率分母固定为每币种 10,000U 初始资金。</p></section>
<section><h2>行情覆盖</h2><div class=\"scroll\"><table><thead><tr><th>币种</th><th>1H K线数</th><th>开始 UTC</th><th>结束 UTC</th></tr></thead><tbody>{coverage_rows}</tbody></table></div></section>
</main></body></html>"""
    (output_dir / "report.html").write_text(report, encoding="utf-8")


def main() -> None:
    args = parse_args()
    output_dir = args.output_dir.resolve()
    output_dir.mkdir(parents=True, exist_ok=True)
    config = Config(symbols=tuple(symbol.strip().upper() for symbol in args.symbols))
    start_ts = int(pd.Timestamp(args.start_utc).timestamp() * 1000)
    end_ts = int(pd.Timestamp(args.end_utc).timestamp() * 1000)
    if start_ts >= end_ts:
        raise ValueError("--start-utc 必须早于 --end-utc")
    client = OkxRestClient()
    all_trades: list[pd.DataFrame] = []
    coverage: list[dict[str, object]] = []

    for symbol in config.symbols:
        print(f"正在下载 {symbol} {config.bar} {args.start_utc} 至 {args.end_utc}…", flush=True)
        candles = fetch_range_with_page_retry(
            client,
            symbol,
            config,
            start_ts=start_ts,
            end_ts=end_ts,
        )
        frame = add_signals(candles_to_frame(candles), config)
        frame = frame[frame["timestamp"] >= pd.Timestamp(args.start_utc)].reset_index(drop=True)
        all_trades.append(simulate_symbol(frame, symbol, config))
        coverage.append(
            {
                "asset": symbol.split("-")[0],
                "symbol": symbol,
                "bars": len(frame),
                "start_utc": frame["timestamp"].iloc[0].strftime("%Y-%m-%d %H:%M"),
                "end_utc": frame["timestamp"].iloc[-1].strftime("%Y-%m-%d %H:%M"),
            }
        )

    trades = pd.concat(all_trades, ignore_index=True) if all_trades else pd.DataFrame()
    if not trades.empty:
        trades = trades.sort_values(["asset", "entry_time_utc"]).reset_index(drop=True)
    summary = make_summary(trades, coverage, config)
    pnl_matrix = period_matrix(trades, "pnl_u")
    pct_matrix = period_matrix(trades, "pnl_pct_on_10000u")
    trades.to_csv(output_dir / "trades.csv", index=False, encoding="utf-8-sig")
    summary.to_csv(output_dir / "summary.csv", index=False, encoding="utf-8-sig")
    pnl_matrix.to_csv(output_dir / "monthly_pnl_u.csv", encoding="utf-8-sig")
    pct_matrix.to_csv(output_dir / "monthly_return_pct.csv", encoding="utf-8-sig")
    (output_dir / "run_manifest.json").write_text(
        json.dumps(
            {
                "strategy": "ema233_proximity_bear_reversal_short",
                "config": asdict(config),
                "coverage": coverage,
                "requested_start_utc": args.start_utc,
                "requested_end_utc": args.end_utc,
                "intrabar_tie_policy": "stop_first",
                "output_files": ["report.html", "trades.csv", "summary.csv", "monthly_pnl_u.csv", "monthly_return_pct.csv"],
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    write_report(output_dir, config, summary, pnl_matrix, pct_matrix, coverage)
    print(f"完成：{output_dir}")


if __name__ == "__main__":
    main()
