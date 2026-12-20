"""Durable order intents for the isolated XZZB B execution path."""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from decimal import Decimal
import time

from okx_quant.app_paths import state_dir_path
from okx_quant.candle_cache import merge_candles
from okx_quant.candle_continuity import bar_step_ms


def state_path(account_uid: str, environment: str, instrument: str) -> Path:
    identity = json.dumps([account_uid, environment, instrument], separators=(",", ":"))
    key = hashlib.sha256(identity.encode()).hexdigest()
    return state_dir_path() / "xzzb_weekly_b" / key


@contextmanager
def execution_lock(base: Path):
    """Hold a separate SQLite lock for the lifetime of this strategy session."""
    base.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(base) + ".lock.db", timeout=0)
    try:
        connection.execute("CREATE TABLE IF NOT EXISTS session_lock (id INTEGER PRIMARY KEY)")
        connection.execute("BEGIN EXCLUSIVE")
        yield
    finally:
        connection.close()


def read_state(base: Path) -> dict:
    path = Path(str(base) + ".json")
    if not path.exists():
        return {}
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict) or value.get("version") != 1:
        raise RuntimeError("XZZB B 状态版本无效，请人工核查")
    return value


def write_state(base: Path, state: dict) -> None:
    path = Path(str(base) + ".json")
    temporary = Path(str(base) + ".tmp")
    with temporary.open("w", encoding="utf-8") as stream:
        json.dump({"version": 1, **state}, stream, ensure_ascii=False)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


def _position(engine, credentials, config, instrument):
    last_error = None
    for attempt in range(8):
        try:
            positions = engine._client.get_positions(
                credentials, environment=config.environment,
                inst_type=instrument.inst_type, prefer_cache=False,
            )
            return [p for p in positions if p.inst_id == instrument.inst_id and p.position != 0]
        except Exception as exc:
            last_error = exc
            if attempt < 7 and engine._stop_event.wait(0.5):
                break
    raise RuntimeError(f"XZZB B 无法确认交易所最新持仓：{last_error or '读取中断'}")


def _history_through_cursor(engine, inst_id, bar, rows, cursor_close_ts):
    """Page older confirmed candles until the durable decision cursor is covered."""
    if cursor_close_ts is None or not rows or rows[0].ts <= cursor_close_ts:
        return rows
    before = rows[0].ts
    for _ in range(100):
        page = engine._client.get_candles_history_before(inst_id, bar, before, 100)
        if not page:
            raise RuntimeError(f"XZZB B {bar} 历史补查未覆盖已处理游标，禁止跳过信号")
        older = [item for item in page if item.ts < before]
        if not older:
            raise RuntimeError(f"XZZB B {bar} 历史分页没有前进，禁止跳过信号")
        rows = merge_candles(rows, older)
        if rows[0].ts <= cursor_close_ts:
            return rows
        before = rows[0].ts
    raise RuntimeError(f"XZZB B {bar} 历史补查超过安全页数，禁止跳过信号")


def _confirm_order(engine, credentials, config, inst_id, client_id):
    """Require a terminal exchange order with actual fills. Never estimate a fill."""
    for _ in range(30):
        try:
            status = engine._get_order_with_retry(credentials, config, inst_id=inst_id, cl_ord_id=client_id)
        except Exception:
            # A missing order response is inconclusive: a market order may already
            # have filled. Keep the durable intent and try again after the pause.
            if engine._stop_event.wait(1):
                break
            continue
        if status.state.lower() in {"filled", "canceled", "order_failed"}:
            qty = status.filled_size or Decimal(0)
            if qty > 0 and (status.avg_price is None or status.avg_price <= 0):
                raise RuntimeError("XZZB B 成交均价未确认，保留意图等待核查")
            return qty, status.avg_price, str(status.raw.get("fillTime") or status.raw.get("uTime") or "")
        if engine._stop_event.wait(1):
            break
    raise RuntimeError("XZZB B 委托尚未确认终态，保留意图等待恢复")


def _positions_match(positions, owned):
    if not owned:
        return not positions
    if len(positions) != 1:
        return False
    position = positions[0]
    actual_side = ("long" if position.position > 0 else "short") if position.pos_side == "net" else position.pos_side
    return (
        actual_side == owned["side"]
        and abs(position.position) == Decimal(owned["qty"])
        and position.avg_price is not None
        and position.avg_price == Decimal(owned["price"])
    )


def _reconcile(engine, credentials, config, instrument, base, state):
    pending = state.get("pending")
    if pending:
        qty, price, fill_time = _confirm_order(engine, credentials, config, instrument.inst_id, pending["client_id"])
        if pending["kind"] == "entry" and qty > 0:
            state["owned"] = {
                "side": pending["side"], "qty": str(qty), "price": str(price),
                "fill_time": fill_time,
            }
        elif pending["kind"] == "exit" and qty > 0:
            owned = state.get("owned")
            if not owned or qty > Decimal(owned["qty"]):
                raise RuntimeError("XZZB B 平仓成交数量与记录不符")
            remaining = Decimal(owned["qty"]) - qty
            if remaining:
                owned["qty"] = str(remaining)
            else:
                state.pop("owned", None)
        state.pop("pending")
    positions = _position(engine, credentials, config, instrument)
    if pending:
        for attempt in range(8):
            if _positions_match(positions, state.get("owned")):
                break
            if attempt == 7 or engine._stop_event.wait(0.5):
                raise RuntimeError("XZZB B 委托终态已知但最新持仓未收敛，保留意图等待恢复")
            positions = _position(engine, credentials, config, instrument)
    owned = state.get("owned")
    if not owned:
        if positions:
            raise RuntimeError("XZZB B 发现未归属持仓，禁止接管或下单")
        if pending:
            write_state(base, state)
        return None
    if len(positions) != 1:
        raise RuntimeError("XZZB B 持仓数量与归属记录不一致，禁止操作")
    position = positions[0]
    actual_side = ("long" if position.position > 0 else "short") if position.pos_side == "net" else position.pos_side
    if actual_side != owned["side"] or abs(position.position) != Decimal(owned["qty"]):
        raise RuntimeError("XZZB B 持仓方向或数量已变化，禁止操作")
    if position.avg_price is None or position.avg_price != Decimal(owned["price"]):
        raise RuntimeError("XZZB B 持仓均价变化或缺失，禁止操作")
    raw_id = str(position.raw.get("posId") or "")
    if not raw_id:
        raise RuntimeError("XZZB B 无法验证持仓身份，禁止操作")
    if owned.get("pos_id") and owned["pos_id"] != raw_id:
        raise RuntimeError("XZZB B 持仓身份变化，禁止操作")
    position_ctime = str(position.raw.get("cTime") or "")
    if owned.get("pos_ctime") and position_ctime and owned["pos_ctime"] != position_ctime:
        raise RuntimeError("XZZB B 持仓创建时间变化，禁止操作")
    if not owned.get("pos_id"):
        owned["pos_id"] = raw_id
    if position_ctime and not owned.get("pos_ctime"):
        owned["pos_ctime"] = position_ctime
    if not owned.get("pos_id") or not owned.get("pos_ctime"):
        raise RuntimeError("XZZB B 无法核验持仓身份时间，禁止操作")
    if owned.get("fill_time") and position_ctime and position_ctime < owned["fill_time"]:
        raise RuntimeError("XZZB B 持仓早于本策略成交，禁止操作")
    if owned.get("pos_id") != raw_id or owned.get("pos_ctime") != position_ctime:
        write_state(base, state)
    elif pending:
        write_state(base, state)
    return owned


def run(engine, credentials, config, signal_instrument, instrument):
    from okx_quant.candle_continuity import bar_step_ms
    from okx_quant.pricing import snap_to_increment
    from okx_quant.strategies.xzzb_weekly import PRESETS, WEEK, aligned_targets, confirmed
    from okx_quant.indicators import atr

    if config.inst_id != instrument.inst_id or signal_instrument.inst_id != instrument.inst_id:
        raise RuntimeError("XZZB B 仅允许信号与下单标的相同")
    preset = PRESETS.get(config.inst_id.split("-")[0].upper())
    if not preset or config.bar not in ("4H", "1D") or config.atr_period not in (10, 14, 20):
        raise RuntimeError("XZZB B 不支持此标的或周期参数")
    base_ccy = config.inst_id.split("-")[0].upper()
    if (
        instrument.inst_type != "SWAP" or instrument.settle_ccy != "USDT"
        or instrument.inst_id.upper() != f"{base_ccy}-USDT-SWAP"
        or str(instrument.ct_val_ccy or "").upper() != base_ccy
        or not instrument.ct_val or instrument.ct_val <= 0
    ):
        raise RuntimeError("XZZB B 实盘仅支持可核验面值的 USDT 本位永续")
    if not config.risk_amount or config.risk_amount <= 0 or config.entry_side_mode != "follow_signal":
        raise RuntimeError("XZZB B 需要正数参考风险金及跟随信号下单")
    if config.position_mode != "net":
        raise RuntimeError("XZZB B 实盘仅支持净持仓模式")
    account = engine._client.get_account_config(credentials, environment=config.environment)
    if account.position_mode != "net_mode":
        raise RuntimeError("XZZB B 需要交易所净持仓模式")
    multiplier = engine._instrument_price_delta_multiplier(instrument) if hasattr(engine, "_instrument_price_delta_multiplier") else instrument.ct_val * (instrument.ct_mult or Decimal(1))
    if multiplier <= 0:
        raise RuntimeError("XZZB B 合约面值无效")
    account_uid = str((account.raw or {}).get("uid") or "").strip()
    if not account_uid:
        raise RuntimeError("XZZB B 无法读取账户 UID，禁止启动")
    base = state_path(account_uid, config.environment, instrument.inst_id)
    with execution_lock(base):
        state = read_state(base)
        if state and (state.get("bar") != config.bar or state.get("atr_period") != config.atr_period):
            raise RuntimeError("XZZB B 参数与持久化状态不一致，需人工核查")
        state.update(bar=config.bar, atr_period=config.atr_period)
        engine._logger("XZZB B 启动 | 无独立止损 | 参考风险金不限制亏损")
        while not engine._stop_event.is_set():
            manual_control = engine.get_manual_trade_control()
            if manual_control.management_mode == "manual":
                engine._logger("XZZB B 检测到人工管理状态，暂停自动下单与反手；恢复自动管理后继续。")
                engine._stop_event.wait(config.poll_seconds)
                continue
            owned = _reconcile(engine, credentials, config, instrument, base, state)
            # Refuse all outstanding orders, including unrelated algorithmic orders.
            errors, complete = [], set()
            pending = engine._client.get_pending_orders(
                credentials, environment=config.environment, inst_types=("SWAP",), limit=100, include_algo=False,
                inst_id=instrument.inst_id, complete_types=complete, errors=errors,
            )
            algo_complete: set[str] = set()
            algo_pending = engine._client._fetch_algo_orders(
                credentials=credentials, environment=config.environment, limit=100, history=False,
                errors=errors, complete_types=algo_complete,
            )
            algo_pending = [item for item in algo_pending if item.inst_id.upper() == instrument.inst_id.upper()]
            if errors or "SWAP" not in complete or algo_complete != {"conditional", "oco", "trigger", "move_order_stop"} or pending or algo_pending:
                raise RuntimeError("XZZB B 无法确认标的无其他委托，禁止操作")
            now = int(time.time() * 1000)
            cursor = state.get("last_ts")
            rows = engine._get_candles_with_retry(config.inst_id, config.bar, limit=300)
            weeks = engine._get_candles_with_retry(config.inst_id, "1W", limit=300)
            rows = _history_through_cursor(engine, config.inst_id, config.bar, rows, cursor)
            weeks = _history_through_cursor(engine, config.inst_id, "1W", weeks, cursor)
            rows = confirmed(rows, bar_step_ms(config.bar), now)
            weeks = confirmed(weeks, WEEK, now)
            if len(rows) < max(50, config.atr_period + 1) or len(weeks) < 50:
                raise RuntimeError("XZZB B EMA/ATR 指标预热数据不足")
            if len(weeks) < 250:
                engine._logger(f"XZZB B 周线历史仅 {len(weeks)} 根，EMA250 使用有限历史初始化")
            if now - (rows[-1].ts + bar_step_ms(config.bar)) >= bar_step_ms(config.bar):
                raise RuntimeError("XZZB B 交易周期行情过期")
            if now - (weeks[-1].ts + WEEK) >= WEEK:
                raise RuntimeError("XZZB B 周线行情过期")
            targets = aligned_targets(weeks, rows, config.bar)
            ts_values = [row.ts + bar_step_ms(config.bar) for row in rows]
            target = targets[-1]
            if target is None:
                raise RuntimeError("XZZB B 最新周线不可用")
            ts = ts_values[-1]
            if cursor is not None and cursor > ts:
                raise RuntimeError("XZZB B 已处理游标晚于最新收盘，需人工核查")
            if cursor == ts:
                engine._stop_event.wait(config.poll_seconds)
                continue
            first_new = max(0, next((index for index, close_ts in enumerate(ts_values)
                                     if cursor is None or close_ts > cursor), len(ts_values)))
            missed_targets = targets[first_new:]
            if any(value is None for value in missed_targets):
                raise RuntimeError("XZZB B 历史补查缺少可用周线状态，禁止跳过信号")
            side = "long" if target == 1 else "short" if target == -1 else None
            missed_mismatch = bool(owned and any(
                ("long" if value == 1 else "short" if value == -1 else None) != owned["side"]
                for value in missed_targets
            ))
            if owned and (owned["side"] != side or missed_mismatch):
                close_side = "sell" if owned["side"] == "long" else "buy"
                cid = engine._next_client_order_id(role="exit")
                state["pending"] = {"kind": "exit", "client_id": cid}
                write_state(base, state)
                engine._client.place_simple_order(
                    credentials, config, inst_id=instrument.inst_id, side=close_side,
                    size=Decimal(owned["qty"]), ord_type="market", pos_side=None,
                    cl_ord_id=cid, reduce_only=True, instrument=instrument,
                )
                owned = _reconcile(engine, credentials, config, instrument, base, state)
                if owned:
                    raise RuntimeError("XZZB B 平仓未完成，禁止反手")
            if side and not owned:
                distance = atr(rows, config.atr_period)[-1]
                if distance is None or distance <= 0:
                    raise RuntimeError("XZZB B ATR 无效")
                size = snap_to_increment(config.risk_amount / (distance * multiplier), instrument.lot_size, "down")
                if size < instrument.min_size:
                    raise RuntimeError("XZZB B 计算数量低于最小下单量")
                cid = engine._next_client_order_id(role="entry")
                state["pending"] = {"kind": "entry", "client_id": cid, "side": side}
                write_state(base, state)
                engine._client.place_simple_order(
                    credentials, config, inst_id=instrument.inst_id,
                    side="buy" if side == "long" else "sell", size=size,
                    ord_type="market", pos_side=None, cl_ord_id=cid,
                    reduce_only=False, instrument=instrument,
                )
                owned = _reconcile(engine, credentials, config, instrument, base, state)
                if not owned:
                    raise RuntimeError("XZZB B 开仓没有确认成交")
            state["last_ts"] = ts
            write_state(base, state)
            engine._logger(f"XZZB B 已处理收盘 | ts={ts} | 目标={side or '空仓'}")
            engine._stop_event.wait(config.poll_seconds)
