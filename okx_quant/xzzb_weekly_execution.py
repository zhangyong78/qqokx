"""Durable order intents for the isolated XZZB B execution path."""
from __future__ import annotations

import hashlib
import json
import os
import random
import re
import sqlite3
import tempfile
from contextlib import contextmanager
from pathlib import Path
from decimal import Decimal
import time
from types import SimpleNamespace

from okx_quant.app_paths import state_dir_path
from okx_quant.candle_cache import merge_candles
from okx_quant.candle_continuity import bar_step_ms
from okx_quant.client_order_id import is_session_order_id, session_order_id_matches, session_order_role, strategy_order_identity
from okx_quant.live_instrument_lock import SharedInstrumentBusy, exclusive_live_instrument_session


ATR_STOP_MULTIPLIER = Decimal("3")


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
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    temporary = Path(temporary_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump({"version": 1, **state}, stream, ensure_ascii=False)
            stream.flush()
            os.fsync(stream.fileno())
        for attempt in range(5):
            try:
                os.replace(temporary, path)
                return
            except PermissionError:
                if attempt == 4:
                    raise
                time.sleep(0.1 * (attempt + 1))
    finally:
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass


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


def _transient_order_read_errors(errors) -> bool:
    """Only retry known transport, rate-limit, and temporary server failures."""
    if not errors:
        return False
    for _, error in errors:
        message = str(error).lower()
        cloudflare_403 = "cloudflare" in message and "403" in message
        http_5xx = re.search(r"\bhttp(?:/\d(?:\.\d)?)?\s*5\d\d\b", message)
        okx_rate_limit = (
            re.search(r"\bcode\s*[=:]?\s*50011\b", message)
            or ("50011" in message and any(word in message for word in ("rate", "频繁", "限流")))
        )
        transient = cloudflare_403 or http_5xx or okx_rate_limit or any(token in message for token in (
            "http 429", "429 too many requests", "rate limit", "too many requests", "限流",
            "网络错误", "timeout", "timed out", "connection reset", "connection aborted",
            "connection refused", "remote end closed", "server disconnected", "temporarily unavailable",
        ))
        if transient:
            continue
        return False
    return True


def _confirm_order_status_from_item(item):
    raw = dict(getattr(item, "raw", {}) or {})
    raw.setdefault("uTime", str(getattr(item, "update_time", "") or ""))
    return SimpleNamespace(
        state=str(getattr(item, "state", "") or ""),
        filled_size=getattr(item, "filled_size", None),
        avg_price=getattr(item, "avg_price", None),
        ord_id=str(getattr(item, "order_id", "") or ""),
        raw=raw,
    )


def _lookup_missing_order_status(engine, credentials, config, inst_id, client_id):
    inst_type = "SWAP" if inst_id.upper().endswith("-SWAP") else "FUTURES"
    pending_lookup = getattr(engine._client, "get_pending_orders", None)
    if callable(pending_lookup):
        pending = pending_lookup(
            credentials,
            environment=config.environment,
            inst_types=(inst_type,),
            limit=100,
            include_algo=False,
            inst_id=inst_id,
        )
        match = next((item for item in pending
                      if str(getattr(item, "inst_id", "")).upper() == inst_id.upper()
                      and str(getattr(item, "client_order_id", "")) == client_id), None)
        if match is not None:
            order_id = str(getattr(match, "order_id", "") or "").strip()
            if order_id:
                try:
                    return engine._get_order_with_retry(
                        credentials, config, inst_id=inst_id, ord_id=order_id,
                    )
                except Exception:
                    pass
            return _confirm_order_status_from_item(match)

    history_lookup = getattr(engine._client, "get_order_history", None)
    if callable(history_lookup):
        history = history_lookup(
            credentials,
            environment=config.environment,
            inst_types=(inst_type,),
            limit=100,
            include_algo=False,
        )
        match = next((item for item in history
                      if str(getattr(item, "inst_id", "")).upper() == inst_id.upper()
                      and str(getattr(item, "client_order_id", "")) == client_id), None)
        if match is not None:
            return _confirm_order_status_from_item(match)
    return None


def _confirm_order(engine, credentials, config, inst_id, client_id, order_id=None):
    """Require a terminal exchange order with actual fills. Never estimate a fill."""
    for attempt in range(30):
        try:
            if str(order_id or "").strip():
                status = engine._get_order_with_retry(
                    credentials, config, inst_id=inst_id,
                    ord_id=str(order_id).strip(), cl_ord_id=None,
                )
            else:
                status = engine._get_order_with_retry(
                    credentials, config, inst_id=inst_id, cl_ord_id=client_id,
                )
        except Exception as exc:
            # A missing order response is inconclusive: a market order may already
            # have filled. Reconcile exact client-order identity against terminal
            # order history periodically before deciding it remains unknown.
            message = str(exc).lower()
            missing = any(token in message for token in (
                "查询订单不存在", "订单不存在", "未返回订单状态", "order does not exist",
                "order not found", "order doesn't exist",
            ))
            if missing:
                try:
                    status = _lookup_missing_order_status(
                        engine, credentials, config, inst_id, client_id,
                    )
                except Exception as lookup_exc:
                    raise RuntimeError(
                        f"XZZB B 按客户端订单号查询不到委托，且当前/历史委托核验失败；"
                        f"保留待确认意图，禁止重复下单 | {lookup_exc}"
                    ) from exc
                if status is None:
                    raise RuntimeError(
                        "XZZB B 按客户端订单号查询不到委托，当前委托和历史委托均无匹配记录；"
                        "保留待确认意图，禁止重复下单，需人工核查"
                    ) from exc
            else:
                status = None
            if status is None:
                if engine._stop_event.wait(1):
                    break
                continue
        if not order_id and str(getattr(status, "ord_id", "") or "").strip():
            order_id = str(status.ord_id).strip()
        if status.state.lower() in {"filled", "canceled", "order_failed", "mmp_canceled"}:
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


def _algo_filled_size(raw: dict | None) -> Decimal:
    if not isinstance(raw, dict):
        return Decimal(0)
    for key in ("actualSz", "accFillSz", "fillSz"):
        try:
            value = Decimal(str(raw.get(key) or "0"))
        except Exception:
            continue
        if value > 0:
            return value
    return Decimal(0)


def _optional_true_matches(value) -> bool:
    """Accept omitted optional response fields, while rejecting explicit false."""
    if value is None or str(value).strip() == "":
        return True
    return str(value).strip().lower() in {"true", "1"}


def _cancel_owned_stop_after_exit(engine, credentials, config, instrument, owned):
    stop_id = str(owned.get("stop_algo_cl_ord_id") or "").strip()
    if not stop_id:
        return
    raw = engine._client.get_order_algo(
        credentials, environment=config.environment, inst_id=instrument.inst_id,
        algo_cl_ord_id=stop_id,
    )
    status = str((raw or {}).get("state") or "").lower()
    if status == "live":
        engine._client.cancel_algo_order(
            credentials, environment=config.environment, inst_id=instrument.inst_id,
            algo_cl_ord_id=stop_id,
        )
        raw = engine._client.get_order_algo(
            credentials, environment=config.environment, inst_id=instrument.inst_id,
            algo_cl_ord_id=stop_id,
        )
        status = str((raw or {}).get("state") or "").lower()
    if status not in {"canceled", "order_failed", "partially_failed"}:
        raise RuntimeError(
            f"XZZB B 完整平仓已成交，但本策略保护单撤销状态无法确认 | 委托={stop_id} | 状态={status or '未知'}；保留平仓意图等待恢复"
        )


def _record_triggered_stop(engine, base, state, owned, raw):
    filled = _algo_filled_size(raw)
    if filled <= 0:
        return False
    state["blocked_after_stop_side"] = owned["side"]
    state["last_stop"] = {
        "algo_cl_ord_id": owned.get("stop_algo_cl_ord_id"),
        "entry_price": owned["price"],
        "trigger_price": owned.get("stop_price"),
        "atr_at_entry": owned.get("atr_at_entry"),
        "actual_size": str(filled),
        "actual_price": str(raw.get("actualPx") or raw.get("avgPx") or ""),
        "trigger_time": str(raw.get("triggerTime") or raw.get("actualTime") or ""),
    }
    state.pop("owned", None)
    write_state(base, state)
    engine._logger(f"XZZB B ATR×3止损成交确认 | 原方向={owned['side']} | 成交量={filled}")
    return True


def _ensure_atr_stop(engine, credentials, config, instrument, base, state, owned, current_atr):
    from okx_quant.pricing import snap_to_increment

    migrating_legacy_stop = not owned.get("atr_at_entry")
    atr_at_entry = Decimal(str(owned.get("atr_at_entry") or current_atr or "0"))
    if atr_at_entry <= 0:
        raise RuntimeError("XZZB B 无法确认开仓ATR，暂停设置止损")
    owned["atr_at_entry"] = str(atr_at_entry)
    entry_price = Decimal(str(owned["price"]))
    distance = atr_at_entry * ATR_STOP_MULTIPLIER
    close_side = "sell" if owned["side"] == "long" else "buy"
    stop_price = snap_to_increment(
        entry_price - distance if owned["side"] == "long" else entry_price + distance,
        instrument.tick_size, "down" if owned["side"] == "long" else "up",
    )
    owned["stop_price"] = str(stop_price)
    stop_id = str(owned.get("stop_algo_cl_ord_id") or "").strip()
    if stop_id:
        raw = engine._client.get_order_algo(
            credentials, environment=config.environment, inst_id=instrument.inst_id,
            algo_cl_ord_id=stop_id,
        )
        status = str((raw or {}).get("state") or "").lower()
        if status == "effective":
            raise RuntimeError("XZZB B ATR×3止损已触发，等待持仓与成交回报核对")
        if status == "live":
            actual_trigger = Decimal(str(raw.get("slTriggerPx") or raw.get("triggerPx") or "0"))
            other_stop_fields_match = not (
                str(raw.get("instId") or "").upper() != instrument.inst_id.upper()
                or str(raw.get("side") or "").lower() != close_side
                or actual_trigger != stop_price
                or str(raw.get("slTriggerPxType") or "").lower() != str(config.tp_sl_trigger_type).lower()
                or str(raw.get("reduceOnly") or "").lower() not in {"true", "1"}
                or not _optional_true_matches(raw.get("cxlOnClosePos"))
                or str(raw.get("ordType") or "").lower() != "conditional"
                or str(raw.get("slOrdPx") or "") != "-1"
            )
            actual_size = Decimal(str(raw.get("sz") or "0"))
            expected_size = Decimal(str(owned["qty"]))
            resize_from = Decimal(str(owned.get("stop_resize_from_qty") or "0"))
            resize_matches = resize_from > expected_size and actual_size == resize_from
            stop_matches = other_stop_fields_match and actual_size == expected_size
            if not other_stop_fields_match and not migrating_legacy_stop:
                raise RuntimeError("XZZB B ATR×3止损参数与持仓不一致，暂停自动交易")
            if stop_matches:
                owned.pop("stop_resize_from_qty", None)
                owned.pop("stop_resize_cancel_confirmed", None)
                write_state(base, state)
                return stop_id
            if other_stop_fields_match and resize_matches:
                amend = getattr(engine._client, "amend_algo_order", None)
                if not callable(amend):
                    raise RuntimeError("XZZB B 交易所不支持安全调整保护单数量，保留旧保护并暂停")
                amend(
                    credentials, environment=config.environment, inst_id=instrument.inst_id,
                    algo_cl_ord_id=stop_id, new_size=expected_size,
                )
                resized = engine._client.get_order_algo(
                    credentials, environment=config.environment, inst_id=instrument.inst_id,
                    algo_cl_ord_id=stop_id,
                )
                if (
                    not isinstance(resized, dict)
                    or str(resized.get("state") or "").lower() != "live"
                    or Decimal(str(resized.get("sz") or "0")) != expected_size
                    or str(resized.get("instId") or "").upper() != instrument.inst_id.upper()
                    or str(resized.get("side") or "").lower() != close_side
                    or Decimal(str(resized.get("slTriggerPx") or resized.get("triggerPx") or "0")) != stop_price
                    or str(resized.get("slTriggerPxType") or "").lower() != str(config.tp_sl_trigger_type).lower()
                    or str(resized.get("reduceOnly") or "").lower() not in {"true", "1"}
                    or not _optional_true_matches(resized.get("cxlOnClosePos"))
                    or str(resized.get("ordType") or "").lower() != "conditional"
                    or str(resized.get("slOrdPx") or "") != "-1"
                ):
                    raise RuntimeError("XZZB B ATR×3止损数量调整未能确认，保留调整意图并暂停")
                owned.pop("stop_resize_from_qty", None)
                owned.pop("stop_resize_cancel_confirmed", None)
                write_state(base, state)
                return stop_id
            if not migrating_legacy_stop:
                raise RuntimeError("XZZB B ATR×3止损参数与持仓不一致，暂停自动交易")
            engine._client.cancel_algo_order(
                credentials, environment=config.environment,
                inst_id=instrument.inst_id, algo_cl_ord_id=stop_id,
            )
            canceled = engine._client.get_order_algo(
                credentials, environment=config.environment, inst_id=instrument.inst_id,
                algo_cl_ord_id=stop_id,
            )
            if str((canceled or {}).get("state") or "").lower() != "canceled":
                raise RuntimeError("XZZB B 旧止损撤销未确认，暂停ATR止损迁移")
            owned.pop("stop_algo_cl_ord_id", None)
            owned.pop("stop_resize_cancel_confirmed", None)
            stop_id = ""
            status = "canceled"
        elif status in {"canceled", "order_failed", "partially_failed"} and owned.get("stop_resize_from_qty"):
            # A partial strategy exit can cancel its old reduce-only protection.
            # The durable resize marker authorizes recreating only the remainder.
            owned.pop("stop_algo_cl_ord_id", None)
            owned["stop_resize_cancel_confirmed"] = True
            stop_id = ""
        if status not in {"", "canceled", "order_failed", "partially_failed"}:
            raise RuntimeError("XZZB B ATR×3止损状态无法识别，暂停自动交易")
        owned.pop("stop_algo_cl_ord_id", None)
        stop_id = ""
    if not stop_id:
        stop_id = engine._next_client_order_id(role="xzzbsl")
        owned["stop_algo_cl_ord_id"] = stop_id
        write_state(base, state)
    engine._client.place_stop_loss_algo_order(
        credentials, config, inst_id=instrument.inst_id, side=close_side,
        size=Decimal(str(owned["qty"])), pos_side=None,
        stop_loss_trigger_price=stop_price, algo_cl_ord_id=stop_id,
    )
    raw = engine._client.get_order_algo(
        credentials, environment=config.environment, inst_id=instrument.inst_id,
        algo_cl_ord_id=stop_id,
    )
    if not isinstance(raw, dict) or str(raw.get("state") or "").lower() != "live":
        raise RuntimeError("XZZB B ATR×3止损未确认在交易所生效，暂停后续信号交易")
    if (
        Decimal(str(raw.get("slTriggerPx") or raw.get("triggerPx") or "0")) != stop_price
        or Decimal(str(raw.get("sz") or "0")) != Decimal(str(owned["qty"]))
        or str(raw.get("instId") or "").upper() != instrument.inst_id.upper()
        or str(raw.get("side") or "").lower() != close_side
        or str(raw.get("slTriggerPxType") or "").lower() != str(config.tp_sl_trigger_type).lower()
        or str(raw.get("reduceOnly") or "").lower() not in {"true", "1"}
        or not _optional_true_matches(raw.get("cxlOnClosePos"))
        or str(raw.get("ordType") or "").lower() != "conditional"
        or str(raw.get("slOrdPx") or "") != "-1"
    ):
        raise RuntimeError("XZZB B 交易所ATR×3止损参数与请求不一致，暂停自动交易")
    owned.pop("stop_resize_from_qty", None)
    owned.pop("stop_resize_cancel_confirmed", None)
    write_state(base, state)
    engine._logger(
        f"XZZB B ATR×3止损已确认 | 方向={owned['side']} | 开仓均价={entry_price} | "
        f"开仓ATR={atr_at_entry} | 止损距离={distance} | 止损价={stop_price} | 委托={stop_id}"
    )
    if migrating_legacy_stop:
        engine._logger("XZZB B 旧持仓缺少开仓ATR记录，按迁移时最新收盘ATR重设保护")
    return stop_id


def _atr_at_fill(rows, bar, period, fill_time):
    from okx_quant.indicators import atr

    closes = [index for index, row in enumerate(rows)
              if row.ts + bar_step_ms(bar) <= int(fill_time)]
    if not closes:
        return None
    values = atr(rows, int(period))
    value = values[closes[-1]]
    return value if value is not None and value > 0 else None


def _reconcile(engine, credentials, config, instrument, base, state):
    pending = state.get("pending")
    if pending:
        qty, price, fill_time = _confirm_order(
            engine, credentials, config, instrument.inst_id,
            pending["client_id"], pending.get("ord_id"),
        )
        if pending["kind"] == "entry" and qty > 0:
            state["owned"] = {
                "side": pending["side"], "qty": str(qty), "price": str(price),
                "fill_time": fill_time, "atr_at_entry": str(pending.get("atr_at_entry") or ""),
                "entry_record_revision": pending.get("entry_record_revision", 1),
            }
        elif pending["kind"] == "exit" and qty > 0:
            owned = state.get("owned")
            if not owned or qty > Decimal(owned["qty"]):
                raise RuntimeError("XZZB B 平仓成交数量与记录不符")
            previous_qty = Decimal(owned["qty"])
            remaining = previous_qty - qty
            if remaining:
                owned["qty"] = str(remaining)
                if str(owned.get("stop_algo_cl_ord_id") or "").strip():
                    owned["stop_resize_from_qty"] = str(previous_qty)
                state.pop("pending")
                write_state(base, state)
            else:
                _cancel_owned_stop_after_exit(engine, credentials, config, instrument, owned)
                state.pop("owned", None)
        state.pop("pending", None)
    owned = state.get("owned")
    positions = _position(engine, credentials, config, instrument)
    if owned is None:
        if pending:
            write_state(base, state)
        return None
    if not positions:
        stop_id = str(owned.get("stop_algo_cl_ord_id") or "").strip()
        stop_state = ""
        stop_filled = Decimal(0)
        if stop_id:
            raw = engine._client.get_order_algo(
                credentials, environment=config.environment, inst_id=instrument.inst_id,
                algo_cl_ord_id=stop_id,
            )
            stop_state = str((raw or {}).get("state") or "").lower()
            stop_filled = _algo_filled_size(raw)
            if stop_state == "effective" and stop_filled == Decimal(owned["qty"]):
                _record_triggered_stop(engine, base, state, owned, raw)
                return None
            if stop_state == "live":
                raise RuntimeError(
                    f"XZZB B 交易所净持仓为空，但本策略止损单仍显示生效 | "
                    f"止损委托={stop_id} | 状态={stop_state} | 本地记录数量={owned['qty']}"
                )
            if stop_state not in {"effective", "canceled", "order_failed", "partially_failed"}:
                raise RuntimeError(
                    f"XZZB B 交易所净持仓为空，但本策略止损状态无法确认 | "
                    f"止损委托={stop_id} | 状态={stop_state or '未知'}"
                )
            if stop_state == "effective" and stop_filled > Decimal(owned["qty"]):
                raise RuntimeError("XZZB B 止损实际成交数量超过本地记录，需人工核对")

        pending_errors: list[str] = []
        pending_complete: set[str] = set()
        pending_orders = engine._client.get_pending_orders(
            credentials, environment=config.environment, inst_types=(instrument.inst_type,),
            limit=100, include_algo=False, inst_id=instrument.inst_id,
            complete_types=pending_complete, errors=pending_errors,
        )
        if pending_errors or instrument.inst_type not in pending_complete or pending_orders:
            raise RuntimeError(
                "XZZB B 交易所净持仓为空，但普通委托未能完整核验或仍有挂单；保留本地记录并暂停"
            )

        state["last_flat_reconcile"] = {
            "side": owned["side"],
            "recorded_qty": str(owned["qty"]),
            "stop_algo_cl_ord_id": stop_id,
            "stop_state": stop_state or "none",
            "stop_filled_size": str(stop_filled),
            "observed_at": str(int(time.time() * 1000)),
        }
        state.pop("owned", None)
        state["startup_entry_skip_pending"] = True
        if stop_state == "effective":
            state["blocked_after_stop_side"] = owned["side"]
        write_state(base, state)
        engine._logger(
            f"XZZB B 已核实交易所净持仓为空，归档无对应仓位的本地记录 | "
            f"原方向={owned['side']} | 原记录数量={owned['qty']} | 止损状态={stop_state or '无'} | "
            "未发送平仓单；首次新信号按启动规则跳过"
        )
        return None
    if len(positions) != 1:
        raise RuntimeError(
            f"XZZB B 本地记录为{owned['side']} {owned['qty']}，但交易所返回 "
            f"{len(positions)} 条该合约非零合计持仓；需人工核对"
        )
    position = positions[0]
    actual_side = "long" if position.position > 0 else "short"
    if actual_side != owned["side"]:
        raise RuntimeError("XZZB B 合计持仓方向与本策略持仓方向不一致，禁止平仓")

    stop_id = str(owned.get("stop_algo_cl_ord_id") or "")
    if stop_id:
        raw = engine._client.get_order_algo(
            credentials, environment=config.environment, inst_id=instrument.inst_id,
            algo_cl_ord_id=stop_id,
        )
        stop_state = str((raw or {}).get("state") or "").lower()
        if stop_state == "effective":
            filled = _algo_filled_size(raw)
            remaining = Decimal(owned["qty"]) - filled
            if filled <= 0 or remaining < 0:
                raise RuntimeError("XZZB B 止损成交数量无法确认，保留持仓记录并需人工核对")
            if remaining == 0:
                _record_triggered_stop(engine, base, state, owned, raw)
                return None
            owned["qty"] = str(remaining)
            owned.pop("stop_algo_cl_ord_id", None)
            owned.pop("stop_price", None)
            state["last_stop_partial"] = {
                "filled_size": str(filled),
                "actual_price": str(raw.get("actualPx") or raw.get("avgPx") or ""),
            }
            if abs(position.position) < remaining:
                raise RuntimeError("XZZB B 止损后合计持仓不足本策略剩余数量，需人工核对")
            write_state(base, state)
        elif stop_state != "live" and not (
            owned.get("stop_resize_from_qty")
            and stop_state in {"canceled", "order_failed", "partially_failed"}
        ):
            raise RuntimeError("XZZB B 本策略止损状态无法确认，暂停操作并核对委托")
        if owned.get("stop_resize_from_qty"):
            if stop_state in {"canceled", "order_failed", "partially_failed"}:
                owned["stop_resize_cancel_confirmed"] = True
            else:
                owned.pop("stop_resize_cancel_confirmed", None)
            write_state(base, state)

    if abs(position.position) < Decimal(owned["qty"]):
        raise RuntimeError("XZZB B 合计持仓小于本策略持仓数量，禁止超量平仓并需人工核对")
    if owned.get("stop_resize_from_qty"):
        resize_atr = Decimal(str(owned.get("atr_at_entry") or "0"))
        if resize_atr <= 0 and owned.get("stop_price"):
            entry_price = Decimal(str(owned["price"]))
            resize_atr = abs(entry_price - Decimal(str(owned["stop_price"]))) / ATR_STOP_MULTIPLIER
        if resize_atr <= 0:
            raise RuntimeError("XZZB B 部分平仓后无法恢复原止损价，保留数量调整意图并暂停")
        _ensure_atr_stop(engine, credentials, config, instrument, base, state, owned, resize_atr)
    if pending:
        write_state(base, state)
    return owned


def _legacy_bnb_matches_exchange(engine, credentials, config, instrument, owned, positions):
    identity = strategy_order_identity(engine._session_id, engine._strategy_name)
    stop_id = str(owned.get("stop_algo_cl_ord_id") or "")
    if not session_order_id_matches(stop_id, identity) or session_order_role(stop_id) != "xzz":
        return False
    filled_at = str(owned.get("fill_time") or "")
    if len(positions) != 1 or not filled_at.isdecimal() or owned.get("side") not in {"long", "short"}:
        return False
    position = positions[0]
    opened_at = str((position.raw or {}).get("cTime") or "")
    quantity = Decimal(owned["qty"])
    entry_side, exit_side = ("buy", "sell") if owned["side"] == "long" else ("sell", "buy")
    if (
        not opened_at.isdecimal() or not 0 < int(opened_at) <= int(filled_at)
        or quantity <= 0 or abs(position.position) < quantity
        or (position.position > 0) != (entry_side == "buy")
        or position.mgn_mode != config.trade_mode or position.pos_side != "net"
    ):
        return False
    orders = engine._client.get_order_history(
        credentials, environment=config.environment, inst_types=(instrument.inst_type,),
        limit=100, include_algo=False,
    )
    matches = []
    for order in orders:
        if order.inst_id != instrument.inst_id or not order.filled_size:
            continue
        order_time = str((order.raw or {}).get("fillTime") or (order.raw or {}).get("uTime") or "")
        if not order_time.isdecimal():
            return False
        if order.side == exit_side and int(order_time) >= int(filled_at):
            return False
        if (order_time == filled_at and order.side == entry_side and order.td_mode == config.trade_mode
                and order.state in {"filled", "canceled"} and order.filled_size == quantity
                and order.avg_price == Decimal(owned["price"])
                and session_order_id_matches(order.client_order_id, identity)
                and session_order_role(order.client_order_id) == "ent"):
            matches.append(order)
    if len(matches) != 1:
        return False
    stop = engine._client.get_order_algo(
        credentials, environment=config.environment,
        inst_id=instrument.inst_id, algo_cl_ord_id=stop_id,
    ) or {}
    stop_price = Decimal(str(owned.get("stop_price") or "0"))
    return (
        stop_price > 0 and stop.get("algoClOrdId") == stop_id
        and stop.get("instId") == instrument.inst_id and stop.get("state") == "live"
        and stop.get("ordType") == "conditional" and stop.get("slOrdPx") == "-1"
        and stop.get("side") == exit_side and str(stop.get("reduceOnly")).lower() in {"true", "1"}
        and _optional_true_matches(stop.get("cxlOnClosePos"))
        and stop.get("slTriggerPxType") == config.tp_sl_trigger_type
        and Decimal(str(stop.get("slTriggerPx") or "0")) == stop_price
        and Decimal(str(stop.get("sz") or "0")) == quantity
    )


def run(engine, credentials, config, signal_instrument, instrument):
    from okx_quant.candle_continuity import bar_step_ms
    from okx_quant.pricing import snap_to_increment
    from okx_quant.strategies.xzzb_weekly import BEST_PRESETS, aligned_targets, backtest_confirmation_bar, confirmed
    from okx_quant.indicators import atr

    if config.inst_id != instrument.inst_id or signal_instrument.inst_id != instrument.inst_id:
        raise RuntimeError("XZZB B 仅允许信号与下单标的相同")
    preset = BEST_PRESETS.get(config.inst_id.split("-")[0].upper())
    if not preset or config.bar not in ("1H", "4H", "1D") or config.atr_period not in (10, 14, 15, 20):
        raise RuntimeError("XZZB B 不支持此标的或周期参数")
    try:
        confirmation_bar = backtest_confirmation_bar(config.bar, getattr(config, "mtf_filter_bar", None))
    except ValueError as exc:
        raise RuntimeError(f"XZZB B 过滤周期无效：{exc}") from exc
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
    account_reader = lambda: engine._client.get_account_config(credentials, environment=config.environment)
    retry_policy = getattr(engine, "_retry_policy", None)
    if callable(getattr(retry_policy, "call_okx_read_with_retry", None)):
        account = retry_policy.call_okx_read_with_retry("读取XZZB B账户配置", account_reader)
    else:
        account = account_reader()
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
        if (
            base_ccy == "BNB" and state.get("owned") and not state.get("pending")
            and state["owned"].get("entry_record_revision", 1) != 2
        ):
            existing_positions = _position(engine, credentials, config, instrument)
            if existing_positions:
                if not _legacy_bnb_matches_exchange(
                    engine, credentials, config, instrument, state["owned"], existing_positions,
                ):
                    reason = "BNB XZZB 历史持仓不再自动恢复；原成交或保护单无法核验，请人工核查"
                    engine._logger(reason)
                    raise RuntimeError(reason)
                state["owned"]["entry_record_revision"] = 2
                write_state(base, state)
                engine._logger("BNB XZZB 历史持仓已核对原成交与保护单，按原记录数量恢复")
        if "startup_entry_skip_pending" not in state:
            state["startup_entry_skip_pending"] = bool(
                state.get("last_ts") is None and not state.get("owned") and not state.get("pending")
            )
        if state and (
            state.get("bar") != config.bar
            or state.get("confirmation_bar", "1W") != confirmation_bar
        ):
            if state.get("owned") or state.get("pending"):
                raise RuntimeError("XZZB B 信号周期或过滤周期与持仓状态不一致，需先核清活动持仓")
            state.pop("last_ts", None)
            engine._logger("XZZB B 已空仓，周期配置更新；清除旧信号游标后从最新收盘继续")
        if state and state.get("atr_period") != config.atr_period and state.get("pending"):
            raise RuntimeError("XZZB B 有待确认委托且ATR参数已变化，需人工核查")
        if state and state.get("atr_period") != config.atr_period:
            if state.get("owned") and not state["owned"].get("atr_at_entry"):
                state["owned"]["legacy_atr_period"] = int(state.get("atr_period") or config.atr_period)
            engine._logger(
                f"XZZB B ATR参数由 {state.get('atr_period')} 调整为 {config.atr_period}；"
                "现有持仓按成交时历史ATR迁移保护"
            )
        state.update(bar=config.bar, confirmation_bar=confirmation_bar, atr_period=config.atr_period)
        write_state(base, state)
        cycle_wait = float(config.poll_seconds)
        order_read_failures = 0
        order_read_warning_at = None

        def defer_transient_order_read(reason):
            nonlocal order_read_failures, order_read_warning_at
            now_mono = time.monotonic()
            if order_read_warning_at is None or now_mono - order_read_warning_at >= 30:
                engine._logger(reason)
                order_read_warning_at = now_mono
            base_wait = max(
                cycle_wait,
                min(60.0, max(cycle_wait, 1.0) * 2 ** min(order_read_failures, 6)),
            )
            order_read_failures += 1
            engine._stop_event.wait(base_wait + random.uniform(0.0, min(1.0, base_wait * 0.1)))

        engine._logger(
            f"XZZB B 启动 | 信号周期={config.bar} | 已收盘{confirmation_bar}同色过滤 | "
            f"固定开仓ATR{config.atr_period}×3止损 | 交易所条件单保护"
        )
        while not engine._stop_event.is_set():
            manual_control = engine.get_manual_trade_control()
            if manual_control.management_mode == "manual":
                engine._logger("XZZB B 检测到人工管理状态，暂停自动下单与反手；恢复自动管理后继续。")
                engine._stop_event.wait(cycle_wait)
                continue
            owned = _reconcile(engine, credentials, config, instrument, base, state)
            # Keep unknown/manual orders blocked while allowing other sessions' tagged orders.
            errors, complete = [], set()
            pending = engine._client.get_pending_orders(
                credentials, environment=config.environment, inst_types=("SWAP",), limit=100, include_algo=False,
                inst_id=instrument.inst_id, complete_types=complete, errors=errors,
            )
            if errors or "SWAP" not in complete:
                if not _transient_order_read_errors(errors):
                    raise RuntimeError(
                        f"XZZB B 委托读取返回永久错误或未完整分页，需人工核查；禁止自动操作 | "
                        f"{errors or f'complete={sorted(complete)} expected=SWAP'}"
                    )
                reason = f"XZZB B 委托读取未完成，保持保护并暂停新操作；等待重读 | {errors or 'SWAP 查询未完整'}"
                defer_transient_order_read(reason)
                continue
            if pending:
                raise RuntimeError("XZZB B 检测到标的普通活动委托，需人工核查；禁止自动操作")
            algo_complete: set[str] = set()
            algo_pending = engine._client._fetch_algo_orders(
                credentials=credentials, environment=config.environment, limit=100, history=False,
                errors=errors, complete_types=algo_complete,
            )
            expected_algo_types = {"conditional", "oco", "trigger", "move_order_stop"}
            if errors or algo_complete != expected_algo_types:
                if not _transient_order_read_errors(errors):
                    raise RuntimeError(
                        f"XZZB B 算法委托读取返回永久错误或未完整分页，需人工核查；禁止自动操作 | "
                        f"{errors or f'complete={sorted(algo_complete)} expected={sorted(expected_algo_types)}'}"
                    )
                reason = f"XZZB B 算法委托读取未完成，保持现有保护并暂停新操作；等待重读 | {errors or sorted(expected_algo_types - algo_complete)}"
                defer_transient_order_read(reason)
                continue
            algo_pending = [item for item in algo_pending if item.inst_id.upper() == instrument.inst_id.upper()]
            stop_id = str(owned.get("stop_algo_cl_ord_id") or "") if owned else ""
            from okx_quant.client_order_id import session_order_id_matches, strategy_order_identity
            own_identity = strategy_order_identity(engine._session_id, engine._strategy_name)
            owned_stop_orders = [
                item for item in algo_pending
                if stop_id and (item.algo_client_order_id or item.client_order_id) == stop_id
            ]
            other_algo_orders = [item for item in algo_pending if item not in owned_stop_orders]
            foreign_algo_orders = [
                item for item in other_algo_orders
                if (
                    session_order_id_matches(item.algo_client_order_id or item.client_order_id, own_identity)
                    or not is_session_order_id(item.algo_client_order_id or item.client_order_id)
                    or session_order_role(item.algo_client_order_id or item.client_order_id) in {"ent", "exi"}
                )
            ]
            if foreign_algo_orders:
                raise RuntimeError("XZZB B 检测到其他策略算法委托，需人工核查；禁止自动操作")
            if stop_id and len(owned_stop_orders) != 1 and not (
                len(owned_stop_orders) == 0
                and owned
                and owned.get("stop_resize_from_qty")
                and owned.get("stop_resize_cancel_confirmed")
            ):
                raise RuntimeError("XZZB B 检测到记录保护单缺失或重复，需人工核查；禁止自动操作")
            if order_read_failures:
                status = "持仓监控中" if owned else "等待信号"
                engine._logger(f"XZZB B 委托读取已恢复 | 状态={status}")
                order_read_failures = 0
                order_read_warning_at = None
            now = int(time.time() * 1000)
            cursor = state.get("last_ts")
            rows = engine._get_candles_with_retry(config.inst_id, config.bar, limit=300)
            higher_rows = engine._get_candles_with_retry(config.inst_id, confirmation_bar, limit=300)
            rows = _history_through_cursor(engine, config.inst_id, config.bar, rows, cursor)
            higher_rows = _history_through_cursor(
                engine, config.inst_id, confirmation_bar, higher_rows, cursor,
            )
            rows = confirmed(rows, bar_step_ms(config.bar), now)
            higher_step = bar_step_ms(confirmation_bar)
            higher_rows = confirmed(higher_rows, higher_step, now)
            if len(rows) < max(50, config.atr_period + 1) or len(higher_rows) < 50:
                raise RuntimeError("XZZB B EMA/ATR 指标预热数据不足")
            if len(higher_rows) < 250:
                engine._logger(
                    f"XZZB B {confirmation_bar}历史仅 {len(higher_rows)} 根，EMA250 使用有限历史初始化"
                )
            if now - (rows[-1].ts + bar_step_ms(config.bar)) >= bar_step_ms(config.bar):
                raise RuntimeError("XZZB B 交易周期行情过期")
            if now - (higher_rows[-1].ts + higher_step) >= higher_step:
                raise RuntimeError(f"XZZB B {confirmation_bar}过滤行情过期")
            current_atr = atr(rows, config.atr_period)[-1]
            if owned:
                if owned.get("legacy_atr_period") and owned.get("fill_time"):
                    migrated_atr = _atr_at_fill(
                        rows, config.bar, owned["legacy_atr_period"], owned["fill_time"],
                    )
                    if migrated_atr is None:
                        raise RuntimeError("XZZB B 无法从开仓历史恢复旧ATR，暂停止损迁移")
                    current_atr = migrated_atr
                _ensure_atr_stop(engine, credentials, config, instrument, base, state, owned, current_atr)
                owned.pop("legacy_atr_period", None)
            targets = aligned_targets(higher_rows, rows, config.bar, higher_bar=confirmation_bar)
            ts_values = [row.ts + bar_step_ms(config.bar) for row in rows]
            target = targets[-1]
            if target is None:
                raise RuntimeError(f"XZZB B 最新{confirmation_bar}过滤状态不可用")
            ts = ts_values[-1]
            if cursor is not None and cursor > ts:
                raise RuntimeError("XZZB B 已处理游标晚于最新收盘，需人工核查")
            side = "long" if target == 1 else "short" if target == -1 else None
            waiting_side = str(state.get("waiting_for_flat_side") or "")
            if waiting_side and side != waiting_side:
                state.pop("waiting_for_flat_side", None)
                waiting_side = ""
            if cursor == ts and not waiting_side:
                engine._stop_event.wait(cycle_wait)
                continue
            first_new = max(0, next((index for index, close_ts in enumerate(ts_values)
                                     if cursor is None or close_ts > cursor), len(ts_values)))
            missed_targets = targets[first_new:]
            if any(value is None for value in missed_targets):
                raise RuntimeError(f"XZZB B 历史补查缺少可用{confirmation_bar}过滤状态，禁止跳过信号")
            blocked_side = str(state.get("blocked_after_stop_side") or "")
            if blocked_side:
                if side == blocked_side:
                    side = None
                elif side is not None:
                    # Resume entries only after a fresh confirmed opposite signal.
                    state.pop("blocked_after_stop_side", None)
            startup_blocked_side = str(state.get("startup_entry_blocked_side") or "")
            if not owned and state.get("startup_entry_skip_pending") and side is not None:
                state["startup_entry_skip_pending"] = False
                state["startup_entry_blocked_side"] = side
                engine._logger(
                    f"XZZB B 首次启动机会已跳过 | 初始方向={side} | 等待失配或相反方向后再开仓"
                )
                side = None
            elif not owned and startup_blocked_side:
                if side == startup_blocked_side:
                    side = None
                else:
                    state.pop("startup_entry_blocked_side", None)
                    if side is not None:
                        engine._logger(f"XZZB B 首次机会跳过结束 | 新方向={side} | 允许开仓")
            missed_mismatch = bool(owned and any(
                ("long" if value == 1 else "short" if value == -1 else None) != owned["side"]
                for value in missed_targets
            ))
            if owned and (owned["side"] != side or missed_mismatch):
                close_side = "sell" if owned["side"] == "long" else "buy"
                try:
                    with exclusive_live_instrument_session(account_uid, config.environment, instrument.inst_id):
                        latest_owned = _reconcile(engine, credentials, config, instrument, base, state)
                        if latest_owned:
                            cid = engine._next_client_order_id(role="exit")
                            state["pending"] = {"kind": "exit", "client_id": cid}
                            write_state(base, state)
                            result = engine._client.place_simple_order(
                                credentials, config, inst_id=instrument.inst_id, side=close_side,
                                size=Decimal(latest_owned["qty"]), ord_type="market", pos_side=None,
                                cl_ord_id=cid, reduce_only=True, instrument=instrument,
                            )
                            order_id = str(getattr(result, "ord_id", "") or "").strip()
                            if order_id:
                                state["pending"]["ord_id"] = order_id
                                write_state(base, state)
                            owned = _reconcile(engine, credentials, config, instrument, base, state)
                        else:
                            owned = None
                except SharedInstrumentBusy:
                    engine._stop_event.wait(cycle_wait)
                    continue
                if owned:
                    raise RuntimeError("XZZB B 平仓未完成，禁止反手")
            if side and not owned:
                try:
                    with exclusive_live_instrument_session(account_uid, config.environment, instrument.inst_id):
                        current_owned = _reconcile(engine, credentials, config, instrument, base, state)
                        aggregate = _position(engine, credentials, config, instrument)
                        aggregate_side = (
                            "long" if aggregate[0].position > 0 else "short"
                        ) if len(aggregate) == 1 else None
                        if current_owned:
                            owned = current_owned
                        elif aggregate and (aggregate_side is None or aggregate_side != side):
                            if state.get("waiting_for_flat_side") != side:
                                engine._logger(
                                    f"XZZB B 反向信号已记录 | 等待账户原方向合计仓位平完后再开{side}"
                                )
                            state["waiting_for_flat_side"] = side
                        else:
                            state.pop("waiting_for_flat_side", None)
                            distance = atr(rows, config.atr_period)[-1]
                            if distance is None or distance <= 0:
                                raise RuntimeError("XZZB B ATR 无效")
                            size = snap_to_increment(config.risk_amount / (distance * multiplier), instrument.lot_size, "down")
                            if size < instrument.min_size:
                                raise RuntimeError("XZZB B 计算数量低于最小下单量")
                            cid = engine._next_client_order_id(role="entry")
                            state["pending"] = {
                                "kind": "entry", "client_id": cid, "side": side,
                                "atr_at_entry": str(distance),
                                "entry_record_revision": 2,
                            }
                            write_state(base, state)
                            result = engine._client.place_simple_order(
                                credentials, config, inst_id=instrument.inst_id,
                                side="buy" if side == "long" else "sell", size=size,
                                ord_type="market", pos_side=None, cl_ord_id=cid,
                                reduce_only=False, instrument=instrument,
                            )
                            order_id = str(getattr(result, "ord_id", "") or "").strip()
                            if order_id:
                                state["pending"]["ord_id"] = order_id
                                write_state(base, state)
                            owned = _reconcile(engine, credentials, config, instrument, base, state)
                            if not owned:
                                raise RuntimeError("XZZB B 开仓没有确认成交")
                            _ensure_atr_stop(engine, credentials, config, instrument, base, state, owned, distance)
                except SharedInstrumentBusy:
                    engine._stop_event.wait(cycle_wait)
                    continue
            state["last_ts"] = ts
            write_state(base, state)
            engine._logger(f"XZZB B 已处理收盘 | ts={ts} | 目标={side or '空仓'}")
            engine._stop_event.wait(cycle_wait)
