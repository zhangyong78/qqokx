from __future__ import annotations

import json
import threading
from hashlib import sha256
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal, ROUND_FLOOR
from hashlib import sha1
from typing import Any
from types import SimpleNamespace

from okx_quant.client_order_id import with_custom_order_id_prefix
from okx_quant.engine import resolve_open_pos_side
from okx_quant.kline_rr_trade import RRTradeEvent, RRTradeLedgerEntry, RRTradeOrderLink, RRTradePlan
from okx_quant.models import Candle, OrderPlan
from okx_quant.okx_client import OkxOrderStatus
from okx_quant.pricing import snap_to_increment
from okx_quant.pending_order_chase import get_pending_order_chase_service
from okx_quant.app_paths import state_dir_path
from okx_quant.okx_client import OkxApiError


_WORKING_STATES = {"live", "partially_filled"}
_CANCELLED_STATES = {"canceled", "mmp_canceled"}
_MINUTE_MS = 60_000
_HOUR_MS = 60 * _MINUTE_MS
_DEFINITE_SUBMIT_REJECTIONS = {
    "50120", "51000", "51004", "51006", "51008", "51044",
    "51046", "51047", "51048", "51049", "51050", "51051", "51052", "51053",
    "51121", "51131",
}


class RRSubmissionRejected(RuntimeError):
    """Typed definite exchange rejection; no order was accepted."""


class RRSubmissionUnknown(RuntimeError):
    """Submit outcome is unknown; only the original client ID may be queried."""
_RR_INTENT_LOCK = threading.RLock()
def _rr_intent_file(path: Any = None):
    return path if path is not None else state_dir_path() / "rr_submission_intents.json"


def _load_submission_intents(path: Any = None) -> dict[str, dict[str, Any]]:
    target = _rr_intent_file(path)
    try:
        raw = json.loads(target.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as exc:
        raise RuntimeError("RR提交意图存储不可读；为避免重复委托已停止提交") from exc
    if not isinstance(raw, dict) or any(not isinstance(value, dict) for value in raw.values()):
        raise RuntimeError("RR提交意图存储格式无效；为避免重复委托已停止提交")
    return raw


def _save_submission_intents(rows: dict[str, dict[str, Any]], path: Any = None) -> None:
    target = _rr_intent_file(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    temp = target.with_suffix(".json.tmp")
    temp.write_text(json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8")
    temp.replace(target)


def clear_rr_submission_intent(plan_id: str, path: Any = None) -> None:
    with _RR_INTENT_LOCK:
        rows = _load_submission_intents(path)
        if rows.pop(str(plan_id), None) is not None:
            _save_submission_intents(rows, path)


def pending_rr_submission_intents(path: Any = None) -> list[dict[str, Any]]:
    with _RR_INTENT_LOCK:
        return [dict(value) for value in _load_submission_intents(path).values()]


def _plan_fingerprint(plan: RRTradePlan) -> dict[str, Any]:
    payload = plan.to_dict()
    payload.pop("created_at", None)
    return payload


def _assert_frozen_api(plan: RRTradePlan, credentials: Any, config: Any) -> None:
    environment = str(getattr(config, "environment", "") or "")
    profile = str(getattr(credentials, "profile_name", "") or "")
    if environment and environment != plan.environment:
        raise RuntimeError("执行环境与RR冻结计划不一致；已阻止委托写操作")
    if profile and profile != plan.profile_name:
        raise RuntimeError("API账户与RR冻结计划不一致；已阻止委托写操作")
    if plan.api_key_fingerprint:
        actual = sha256(str(getattr(credentials, "api_key", "") or "").encode("utf-8")).hexdigest()
        if actual != plan.api_key_fingerprint:
            raise RuntimeError("冻结API凭据已变化；已阻止追单、撤单或保护写操作")


def _parse_optional_decimal(value: object) -> Decimal | None:
    if value is None or not str(value).strip():
        return None
    try:
        return Decimal(str(value))
    except Exception:
        return None


def _trigger_child_order_id(algo: dict[str, Any]) -> str:
    order_ids = algo.get("ordIdList")
    candidates = order_ids if isinstance(order_ids, list) else []
    ids = {str(value).strip() for value in (*candidates, algo.get("ordId"), algo.get("actualOrdId")) if value}
    return next(iter(ids)) if len(ids) == 1 else ""


def _position_matches_direction(position: Any, direction: str) -> bool:
    size = _parse_optional_decimal(getattr(position, "position", None))
    if size is None or size == 0:
        return False
    pos_side = str(getattr(position, "pos_side", "") or "").strip().lower()
    if pos_side in {"long", "short"}:
        return pos_side == direction
    return size > 0 if direction == "long" else size < 0


def best_quote_entry_price(*, plan: RRTradePlan, order_book: Any) -> Decimal:
    """Return the passive best quote required for a chase entry."""
    levels = order_book.bids if plan.direction == "long" else order_book.asks
    if not levels or not levels[0] or levels[0][0] is None:
        side_text = "bid 1" if plan.direction == "long" else "ask 1"
        raise RuntimeError(f"{plan.inst_id} has no usable {side_text} quote")
    price = Decimal(levels[0][0])
    if price <= 0:
        raise RuntimeError(f"{plan.inst_id} returned a non-positive best quote")
    return price


class RRTradeExecutionService:
    """Reconciles one RR-created entry order without creating duplicate exposure."""

    def __init__(self, intent_path: Any = None) -> None:
        self._intent_path = intent_path

    @staticmethod
    def should_monitor_status(status: str) -> bool:
        return str(status or "").strip().lower() in {
            "entry_working",
            "entry_partially_filled",
            "protected",
            "protected_break_even",
            "protected_trailing",
        }

    def activate(self, *, client: Any, credentials: Any, config: Any, plan: RRTradePlan) -> RRTradeLedgerEntry:
        if plan.inst_id.upper().endswith("-SWAP") is False:
            raise ValueError("RR exchange execution currently supports SWAP instruments only")
        _assert_frozen_api(plan, credentials, config)
        if not plan.api_key_fingerprint:
            raise RuntimeError("RR绑定缺少API密钥指纹；请重新确认账户绑定后再提交")
        current_fingerprint = sha256(str(getattr(credentials, "api_key", "") or "").encode("utf-8")).hexdigest()
        if current_fingerprint != plan.api_key_fingerprint:
            raise RuntimeError("冻结API凭据已变化；请重新绑定账户后再提交或接管委托")
        client_id = self._client_id(plan.plan_id, "entry", revision=0)
        entry_price = None
        order_plan = None
        with _RR_INTENT_LOCK:
            intents = _load_submission_intents(self._intent_path)
            intent = intents.get(plan.plan_id)
            if intent is not None:
                if str(intent.get("client_id", "")) != client_id or str(intent.get("profile", "")) != plan.profile_name or str(intent.get("environment", "")) != plan.environment:
                    raise RuntimeError("RR持久提交意图与冻结计划不一致；禁止重提")
                try:
                    recovered = self._lookup_entry_status(
                        client=client, credentials=credentials, config=config, plan=plan,
                        order_id=str(intent.get("order_id", "") or ""), client_id=client_id,
                    )
                except OkxApiError as exc:
                    if str(exc.code or "") == "51603":
                        raise RRSubmissionUnknown("RR_SUBMISSION_UNKNOWN: 原client ID回查暂未找到委托；结果仍未知，保留原意图并禁止自动重复提交") from exc
                    else:
                        raise RRSubmissionUnknown(f"RR_SUBMISSION_UNKNOWN: 原client ID回查失败(code={exc.code})，保留原意图且禁止重复提交") from exc
                except Exception as exc:
                    raise RRSubmissionUnknown("RR_SUBMISSION_UNKNOWN: 原client ID回查失败，保留原意图且禁止重复提交") from exc
                if intent is not None:
                    if intent.get("plan") != _plan_fingerprint(plan):
                        raise RuntimeError("RR待核实提交的冻结计划参数已变化；禁止用新参数接管原委托")
                    raw = recovered.raw if isinstance(recovered.raw, dict) else {}
                    expected_client_key = "algoClOrdId" if plan.is_trigger_entry else "clOrdId"
                    if (str(raw.get("instId") or "").upper() != plan.inst_id.upper()
                            or str(raw.get(expected_client_key) or "") != client_id
                            or not recovered.ord_id
                            or (intent.get("order_id") and recovered.ord_id != intent["order_id"])):
                        raise RuntimeError("原client ID回查返回订单身份不匹配；禁止重复提交")
                    return self._entry_from_order_status(plan=plan, status=recovered, client_id=client_id)
        if intent is None:
            entry_price = self._entry_price(client=client, plan=plan)
            order_plan = self._order_plan(plan=plan, entry_price=entry_price, config=config)
            trigger_limit = plan.trigger_limit_price if plan.entry_execution_mode == "trigger" else None
            if plan.entry_execution_mode == "trigger" and trigger_limit is None:
                raise ValueError("计划委托缺少触发后限价，请重新保存 RR 参数。")
            if plan.entry_execution_mode in {"limit", "trigger", "trigger_market"}:
                limit = trigger_limit if trigger_limit is not None else entry_price
                low, high = min(entry_price, limit), max(entry_price, limit)
                stop, target = plan.stop_loss_price, plan.take_profit_price
                valid = stop < low and target > high if plan.direction == "long" else target < low and stop > high
                if not valid:
                    raise ValueError("止盈或止损与开仓价格的方向不符，请核对入场价、触发后限价和止盈止损。")
            with _RR_INTENT_LOCK:
                intents = _load_submission_intents(self._intent_path)
                if plan.plan_id in intents:
                    raise RuntimeError("RR提交意图被并发创建；请回查原client ID后再操作")
                intents[plan.plan_id] = {"plan_id": plan.plan_id, "profile": plan.profile_name,
                                         "environment": plan.environment, "inst_id": plan.inst_id,
                                         "client_id": client_id, "status": "submitting",
                                         "plan": _plan_fingerprint(plan), "entry_price": str(entry_price)}
                _save_submission_intents(intents, self._intent_path)
        try:
            result = self._submit_entry(client=client, credentials=credentials, config=config,
                                        plan=plan, order_plan=order_plan, client_id=client_id)
        except OkxApiError as exc:
            rejection_code = str(exc.order_code or exc.code or "")
            if rejection_code in _DEFINITE_SUBMIT_REJECTIONS:
                clear_rr_submission_intent(plan.plan_id, self._intent_path)
                raise RRSubmissionRejected(f"RR_SUBMISSION_REJECTED: OKX明确拒绝(code={rejection_code})：{exc}") from exc
            detail = str(exc).split(" | 请求=", 1)[0]
            raise RRSubmissionUnknown(f"RR_SUBMISSION_UNKNOWN: 提交响应不确定(code={exc.code}, http={exc.status})；{detail}；保留原client ID，不重复提交") from exc
        except Exception as exc:
            raise RRSubmissionUnknown(f"RR_SUBMISSION_UNKNOWN: 提交请求异常，保留原client ID并禁止重复提交：{exc}") from exc
        order_id = str(getattr(result, "ord_id", "") or "").strip()
        if not order_id:
            raise RRSubmissionUnknown("RR_SUBMISSION_UNKNOWN: OKX回执缺少订单号，保留原client ID并禁止重复提交")
        with _RR_INTENT_LOCK:
            intents = _load_submission_intents(self._intent_path)
            if plan.plan_id in intents:
                intents[plan.plan_id].update(status="accepted", order_id=order_id)
                _save_submission_intents(intents, self._intent_path)
        return self._entry_from_order_status(plan=plan, status=None, client_id=client_id,
                                             order_id=order_id, price=plan.trigger_limit_price or entry_price,
                                             returned_client_id=str(getattr(result, "cl_ord_id", "") or client_id))

    def _entry_from_order_status(self, *, plan: RRTradePlan, status: Any | None, client_id: str,
                                 order_id: str = "", price: Decimal | None = None,
                                 returned_client_id: str = "") -> RRTradeLedgerEntry:
        if status is not None:
            order_id = str(status.ord_id or "")
            price = status.price or plan.entry_price
            returned_client_id = str(status.client_order_id or client_id)
        size = plan.sizing.contract_size
        now = _utc_now()
        channel = "algo" if plan.is_trigger_entry else "order"
        return RRTradeLedgerEntry(
            entry_id=plan.plan_id,
            status="entry_working",
            plan=plan,
            entry_order=RRTradeOrderLink(
                role="entry",
                channel=channel,
                order_id=order_id,
                client_id=returned_client_id or client_id,
                state=str(getattr(status, "state", "live") or "live"),
                size=size,
                price=price or plan.entry_price,
            ),
            stop_loss_order=self._pending_protection_link(plan=plan, role="stop_loss", size=size),
            take_profit_order=self._pending_protection_link(plan=plan, role="take_profit", size=size),
            filled_size=(status.filled_size or Decimal("0")) if status is not None else Decimal("0"),
            remaining_size=max(size - ((status.filled_size or Decimal("0")) if status is not None else Decimal("0")), Decimal("0")),
            events=(self._event("entry_submitted", f"RR entry submitted at {price or plan.entry_price}"),),
            created_at=now,
            updated_at=now,
        )

    def reconcile(self, *, client: Any, credentials: Any, config: Any, entry: RRTradeLedgerEntry) -> RRTradeLedgerEntry:
        _assert_frozen_api(entry.plan, credentials, config)
        order = entry.entry_order
        if order is None or not order.order_id:
            return self._with_event(entry, status="manual_review", kind="missing_entry_order", message="RR entry order identifier is missing")
        if order.channel == "algo":
            status, child_link = self._lookup_trigger_status(
                client=client, credentials=credentials, config=config, plan=entry.plan,
                order_id=order.order_id, client_id=order.client_id,
            )
            if child_link is not None:
                entry = replace(entry, entry_order=child_link)
                order = child_link
        else:
            status = client.get_order(credentials, config, inst_id=entry.plan.inst_id, ord_id=order.order_id)
        raw = status.raw if isinstance(status.raw, dict) else {}
        returned_inst = str(raw.get("instId") or "").strip().upper()
        returned_ord = str(raw.get("ordId") or "").strip()
        returned_client = str(raw.get("clOrdId") or "").strip()
        expected_client = str(order.client_id or "").strip()
        identity_mismatch = (
            (returned_inst and returned_inst != entry.plan.inst_id.upper())
            or (returned_ord and returned_ord != order.order_id)
            or (returned_client and expected_client and returned_client != expected_client)
            or (str(getattr(status, "ord_id", "") or "").strip()
                and str(status.ord_id).strip() != order.order_id)
            or (str(getattr(status, "client_order_id", "") or "").strip()
                and expected_client and str(status.client_order_id).strip() != expected_client)
        )
        if identity_mismatch:
            return self._with_event(
                entry, status="manual_review", kind="entry_order_identity_mismatch",
                message="RR回读委托与本计划冻结的产品/订单号/client ID不匹配；禁止采用成交量",
            )
        updated = self._reconcile_status(
            client=client,
            credentials=credentials,
            config=config,
            entry=entry,
            exchange_status=status,
        )
        return self._reconcile_position_lifecycle(client=client, credentials=credentials, entry=updated)

    def _reconcile_position_lifecycle(self, *, client: Any, credentials: Any, entry: RRTradeLedgerEntry) -> RRTradeLedgerEntry:
        protected_statuses = {"protected", "protected_break_even", "protected_trailing", "protected_cancelled_remainder"}
        if entry.status not in protected_statuses or entry.filled_size <= 0:
            return entry
        get_positions = getattr(client, "get_positions", None)
        if not callable(get_positions):
            return entry
        positions = get_positions(
            credentials,
            environment=entry.plan.environment,
            inst_type="SWAP",
            prefer_cache=False,
        )
        matching_position = any(
            str(getattr(position, "inst_id", "") or "").strip().upper() == entry.plan.inst_id.upper()
            and _position_matches_direction(position, entry.plan.direction)
            for position in positions
        )
        if matching_position:
            if entry.events and entry.events[-1].kind == "rr_position_absent_once":
                return self._with_event(
                    entry,
                    status=entry.status,
                    kind="rr_position_reappeared",
                    message="Matching RR position is present; cleared the pending absence confirmation",
                )
            return entry
        if entry.events and entry.events[-1].kind == "rr_position_absent_once":
            return self._with_event(
                entry,
                status="closed",
                kind="rr_position_closed_confirmed",
                message="Matching position was absent in two consecutive successful account snapshots; RR monitoring completed",
            )
        return self._with_event(
            entry,
            status=entry.status,
            kind="rr_position_absent_once",
            message="Matching position was absent in one successful account snapshot; waiting for confirmation",
        )

    def cancel(
        self,
        *,
        client: Any,
        credentials: Any,
        config: Any,
        entry: RRTradeLedgerEntry,
        confirmed_for_filled: bool,
    ) -> RRTradeLedgerEntry:
        _assert_frozen_api(entry.plan, credentials, config)
        order = entry.entry_order
        if order is None or not order.order_id:
            return self._with_event(entry, status="manual_review", kind="cancel_failed", message="RR entry order identifier is missing")
        if order.channel == "algo":
            algo = client.get_order_algo(
                credentials, environment=entry.plan.environment, inst_id=entry.plan.inst_id,
                algo_id=order.order_id, algo_cl_ord_id=order.client_id or None,
            )
            if (not isinstance(algo, dict) or algo.get("instId") != entry.plan.inst_id
                    or algo.get("algoId") != order.order_id or algo.get("algoClOrdId") != order.client_id):
                return self._with_event(entry, status="manual_review", kind="cancel_unconfirmed", message="触发委托回查不到；保留ledger并停止撤单重试")
            if str(algo.get("state") or "").lower() == "live":
                client.cancel_algo_order(
                    credentials, environment=entry.plan.environment, inst_id=entry.plan.inst_id,
                    algo_id=order.order_id, algo_cl_ord_id=order.client_id or None,
                )
                confirmed = client.get_order_algo(
                    credentials, environment=entry.plan.environment, inst_id=entry.plan.inst_id,
                    algo_id=order.order_id, algo_cl_ord_id=order.client_id or None,
                )
                if not isinstance(confirmed, dict) or str(confirmed.get("state") or "").lower() not in _CANCELLED_STATES:
                    return self._with_event(entry, status="manual_review", kind="cancel_unconfirmed", message="OKX未确认触发委托撤销；保留ledger并停止重复撤单")
                return self._with_event(entry, status="cancelled", kind="entry_cancelled", message="OKX已确认触发委托撤销", filled_size=Decimal("0"), remaining_size=entry.remaining_size, entry_order=replace(order, state="canceled"))
            if str(algo.get("state") or "").lower() not in {"effective", "partially_effective"}:
                return self._with_event(entry, status="manual_review", kind="cancel_state_unknown", message=f"触发委托状态无法安全撤销：{algo.get('state') or '-'}")
            actual_order_id = _trigger_child_order_id(algo)
            if not actual_order_id:
                return self._with_event(entry, status="manual_review", kind="cancel_child_missing", message="触发已生效但找不到子委托ID；请在OKX核验")
            entry = replace(entry, entry_order=RRTradeOrderLink(role="entry", channel="order", order_id=actual_order_id, client_id=str(algo.get("clOrdId") or ""), state="live", size=order.size, price=order.price))
            order = entry.entry_order
            assert order is not None
        status = client.get_order(credentials, config, inst_id=entry.plan.inst_id, ord_id=order.order_id)
        filled_size, remaining_size = self._fill_sizes(entry=entry, exchange_status=status)
        if filled_size > 0 and not confirmed_for_filled:
            return self._with_event(
                entry,
                status="cancel_confirmation_required",
                kind="cancel_confirmation_required",
                message=f"Entry has filled {filled_size}; confirm to cancel only the unfilled remainder and retain protection",
                filled_size=filled_size,
                remaining_size=remaining_size,
            )
        exchange_state = str(status.state or "").strip().lower()
        if exchange_state in _WORKING_STATES:
            client.cancel_order(credentials, config, inst_id=entry.plan.inst_id, ord_id=order.order_id)
        if filled_size > 0:
            updated = self._with_event(
                entry,
                status="protected_cancelled_remainder",
                kind="entry_remainder_cancelled",
                message="Cancelled unfilled entry remainder; existing filled position remains protected",
                filled_size=filled_size,
                remaining_size=remaining_size,
                entry_order=replace(order, state="canceled"),
            )
            return self._ensure_protection_links(updated)
        return self._with_event(
            entry,
            status="cancelled",
            kind="entry_cancelled",
            message="Cancelled unfilled RR entry",
            filled_size=Decimal("0"),
            remaining_size=remaining_size,
            entry_order=replace(order, state="canceled"),
        )

    def _reconcile_status(
        self,
        *,
        client: Any,
        credentials: Any,
        config: Any,
        entry: RRTradeLedgerEntry,
        exchange_status: OkxOrderStatus,
    ) -> RRTradeLedgerEntry:
        order = entry.entry_order
        assert order is not None
        task = get_pending_order_chase_service().authorized_update(
            runtime=SimpleNamespace(credentials=credentials, environment=entry.plan.environment),
            inst_id=entry.plan.inst_id, status=exchange_status,
            old_price=order.price, old_size=order.size, stop=entry.plan.stop_loss_price,
        )
        if task is not None and task.get("owner") == "rr":
            reference = entry.plan.entry_price
            if entry.filled_size <= 0:
                reference = (exchange_status.avg_price if (exchange_status.filled_size or 0) > 0
                             else exchange_status.price) or reference
            quantity = exchange_status.size or order.size or entry.plan.sizing.contract_size
            old_risk = abs(entry.plan.entry_price-entry.plan.stop_loss_price)
            new_risk = abs(reference-entry.plan.stop_loss_price)
            trigger = entry.plan.management_trigger_price
            if trigger is not None and old_risk > 0:
                trigger_r = abs(trigger-entry.plan.entry_price)/old_risk
                trigger = reference + (Decimal(1) if entry.plan.direction == "long" else Decimal(-1))*trigger_r*new_risk
                trigger = snap_to_increment(trigger, entry.plan.instrument_tick_size, "nearest")
            multiplier = (entry.plan.instrument_ct_val or Decimal(1))*(entry.plan.instrument_ct_mult or Decimal(1))
            sizing = replace(entry.plan.sizing, contract_size=quantity, risk_per_contract=new_risk*multiplier,
                actual_risk_amount=quantity*new_risk*multiplier, base_size=quantity*multiplier,
                notional_usdt=quantity*multiplier*reference)
            plan = replace(entry.plan, entry_execution_mode="limit", entry_price=reference,
                           management_trigger_price=trigger, sizing=sizing)
            entry = replace(entry, plan=plan,
                entry_order=replace(order, price=exchange_status.price or order.price, size=quantity))
        filled_size, remaining_size = self._fill_sizes(entry=entry, exchange_status=exchange_status)
        state = str(exchange_status.state or "").strip().lower()
        order = entry.entry_order
        assert order is not None
        entry_filled_at = entry.entry_filled_at or self._first_fill_time(
            client=client,
            credentials=credentials,
            entry=entry,
            filled_size=filled_size,
        )
        refreshed_order = replace(
            order,
            state=state or order.state,
            size=exchange_status.size or order.size,
            price=exchange_status.price or order.price,
        )
        if filled_size > 0:
            status = "protected" if remaining_size <= 0 else "entry_partially_filled"
            if (
                remaining_size <= 0
                and entry.status in {"protected", "protected_break_even", "protected_trailing"}
                and entry.filled_size == filled_size
                and entry.remaining_size == remaining_size
                and entry.entry_order == refreshed_order
                and entry.entry_filled_at == entry_filled_at
            ):
                return self._apply_stop_management(client=client, credentials=credentials, entry=entry)
            if (
                entry.status == status
                and entry.filled_size == filled_size
                and entry.remaining_size == remaining_size
                and entry.entry_order == refreshed_order
                and entry.entry_filled_at == entry_filled_at
                and entry.stop_loss_order is not None
                and entry.take_profit_order is not None
            ):
                return self._apply_stop_management(client=client, credentials=credentials, entry=entry)
            updated = self._with_event(
                entry,
                status=status,
                kind="entry_fill_detected",
                message=f"RR entry filled {filled_size}; chase is stopped and protection remains active",
                filled_size=filled_size,
                remaining_size=remaining_size,
                entry_order=refreshed_order,
                entry_filled_at=entry_filled_at,
            )
            updated = self._ensure_protection_links(updated)
            updated = self._extract_attached_protection_links(updated, exchange_status=exchange_status)
            return self._apply_stop_management(client=client, credentials=credentials, entry=updated)
        if state in _CANCELLED_STATES:
            return self._with_event(
                entry,
                status="cancelled",
                kind="entry_cancelled",
                message="Exchange reports RR entry cancelled before any fill",
                filled_size=Decimal("0"),
                remaining_size=remaining_size,
                entry_order=refreshed_order,
            )
        if state not in _WORKING_STATES:
            fail_code = (exchange_status.raw or {}).get("failCode") if isinstance(exchange_status.raw, dict) else None
            return self._with_event(
                entry,
                status="manual_review",
                kind="entry_state_unknown",
                message=f"RR 委托状态：{state or '-'}" + (f"（OKX {fail_code}）" if fail_code else ""),
                filled_size=filled_size,
                remaining_size=remaining_size,
                entry_order=refreshed_order,
            )
        if entry.plan.entry_execution_mode != "chase_best_quote":
            return replace(entry, entry_order=refreshed_order, filled_size=filled_size, remaining_size=remaining_size, updated_at=_utc_now())

        target_price = self._entry_price(client=client, plan=entry.plan)
        if refreshed_order.price == target_price:
            return replace(entry, entry_order=refreshed_order, filled_size=filled_size, remaining_size=remaining_size, updated_at=_utc_now())

        client.cancel_order(credentials, config, inst_id=entry.plan.inst_id, ord_id=order.order_id)
        post_cancel = client.get_order(credentials, config, inst_id=entry.plan.inst_id, ord_id=order.order_id)
        post_filled, post_remaining = self._fill_sizes(entry=entry, exchange_status=post_cancel)
        post_state = str(post_cancel.state or "").strip().lower()
        if post_filled > 0:
            updated = self._with_event(
                entry,
                status="protected" if post_remaining <= 0 else "entry_partially_filled",
                kind="fill_during_chase_cancel",
                message="Entry filled while cancelling for chase; replacement was not submitted",
                filled_size=post_filled,
                remaining_size=post_remaining,
                entry_order=replace(refreshed_order, state=post_state, price=post_cancel.price or refreshed_order.price),
            )
            return self._ensure_protection_links(updated)
        if post_state not in _CANCELLED_STATES:
            return self._with_event(
                entry,
                status="manual_review",
                kind="chase_cancel_unconfirmed",
                message="Exchange did not confirm cancellation; replacement was not submitted",
                entry_order=replace(refreshed_order, state=post_state or refreshed_order.state),
            )

        replacement_plan = self._order_plan(plan=entry.plan, entry_price=target_price, config=config)
        revision = len(entry.events) + 1
        client_id = self._client_id(entry.entry_id, "entry", revision=revision)
        result = self._submit_entry(
            client=client,
            credentials=credentials,
            config=config,
            plan=entry.plan,
            order_plan=replacement_plan,
            client_id=client_id,
        )
        replacement_id = str(getattr(result, "ord_id", "") or "").strip()
        if not replacement_id:
            return self._with_event(
                entry,
                status="manual_review",
                kind="chase_replace_missing_id",
                message="Replacement entry response had no order identifier",
                entry_order=replace(refreshed_order, state="canceled"),
            )
        return self._with_event(
            entry,
            status="entry_working",
            kind="entry_repriced",
            message=f"Chase replaced entry at {target_price}",
            filled_size=Decimal("0"),
            remaining_size=entry.plan.sizing.contract_size,
            entry_order=RRTradeOrderLink(
                role="entry",
                channel="order",
                order_id=replacement_id,
                client_id=str(getattr(result, "cl_ord_id", "") or client_id),
                state="live",
                size=entry.plan.sizing.contract_size,
                price=target_price,
            ),
        )

    def _entry_price(self, *, client: Any, plan: RRTradePlan) -> Decimal:
        if plan.entry_execution_mode != "chase_best_quote":
            return plan.entry_price
        return best_quote_entry_price(plan=plan, order_book=client.get_order_book(plan.inst_id, depth=1))

    def _lookup_entry_status(self, *, client: Any, credentials: Any, config: Any, plan: RRTradePlan,
                             order_id: str, client_id: str) -> OkxOrderStatus:
        if not plan.is_trigger_entry:
            return client.get_order(credentials, config, inst_id=plan.inst_id, cl_ord_id=client_id)
        status, _ = self._lookup_trigger_status(
            client=client, credentials=credentials, config=config, plan=plan,
            order_id=order_id, client_id=client_id, resolve_child=False,
        )
        return status

    def _lookup_trigger_status(self, *, client: Any, credentials: Any, config: Any, plan: RRTradePlan,
                               order_id: str, client_id: str,
                               resolve_child: bool = True) -> tuple[OkxOrderStatus, RRTradeOrderLink | None]:
        algo = client.get_order_algo(
            credentials, environment=plan.environment, inst_id=plan.inst_id,
            algo_id=order_id or None, algo_cl_ord_id=client_id or None,
        )
        if not isinstance(algo, dict):
            raise OkxApiError("RR触发委托回查暂未找到，保留原意图", code="51603")
        if (str(algo.get("instId") or "").upper() != plan.inst_id.upper()
                or str(algo.get("algoClOrdId") or "") != client_id
                or (order_id and str(algo.get("algoId") or "") != order_id)):
            raise RuntimeError("RR触发委托身份与冻结计划不匹配")
        state = str(algo.get("state") or "").strip().lower()
        if resolve_child and state in {"effective", "partially_effective"}:
            actual_id = _trigger_child_order_id(algo)
            if not actual_id:
                raise RuntimeError("RR触发委托已触发但OKX未返回子委托ID")
            child = client.get_order(credentials, config, inst_id=plan.inst_id, ord_id=actual_id)
            returned = child.raw if isinstance(child.raw, dict) else {}
            if str(returned.get("instId") or "").upper() != plan.inst_id.upper() or str(returned.get("ordId") or "") != actual_id:
                raise RuntimeError("RR触发后的子委托身份核验失败")
            child_link = RRTradeOrderLink(
                role="entry", channel="order", order_id=actual_id,
                client_id=str(returned.get("clOrdId") or ""), state=child.state,
                size=child.size or plan.sizing.contract_size,
                price=child.price or plan.trigger_limit_price or plan.entry_price,
            )
            return child, child_link
        mapped_state = "canceled" if state in _CANCELLED_STATES else state
        if state not in _WORKING_STATES | _CANCELLED_STATES | {"effective", "partially_effective", "order_failed"}:
            raise RuntimeError(f"RR触发委托处于未支持状态：{state or '-'}")
        size = _parse_optional_decimal(algo.get("sz")) or plan.sizing.contract_size
        price = plan.trigger_limit_price or plan.entry_price
        reported_price = _parse_optional_decimal(algo.get("ordPx") or algo.get("orderPx"))
        if reported_price is not None and reported_price > 0:
            price = reported_price
        return OkxOrderStatus(
            ord_id=str(algo.get("algoId") or order_id), state=mapped_state,
            side=str(algo.get("side") or "") or None, ord_type="trigger", price=price,
            avg_price=_parse_optional_decimal(algo.get("actualPx")), size=size,
            filled_size=Decimal("0"),
            raw={**algo, "ordId": str(algo.get("algoId") or order_id), "clOrdId": str(algo.get("algoClOrdId") or client_id)},
        ), None

    def _order_plan(self, *, plan: RRTradePlan, entry_price: Decimal, config: Any) -> OrderPlan:
        side = "buy" if plan.direction == "long" else "sell"
        position_mode = str(getattr(config, "position_mode", "net") or "net")
        position_config = replace(config, position_mode=position_mode) if hasattr(config, "__dataclass_fields__") else config
        return OrderPlan(
            inst_id=plan.inst_id,
            side=side,
            pos_side=resolve_open_pos_side(position_config, side),
            size=plan.sizing.contract_size,
            take_profit=plan.take_profit_price,
            stop_loss=plan.stop_loss_price,
            entry_reference=(plan.trigger_limit_price or entry_price) if plan.entry_execution_mode == "trigger" else entry_price,
            atr_value=abs(plan.entry_price - plan.stop_loss_price),
            signal=plan.direction,
            candle_ts=0,
            tp_sl_mode="exchange",
        )

    def _submit_entry(self, *, client: Any, credentials: Any, config: Any, plan: RRTradePlan, order_plan: OrderPlan, client_id: str) -> Any:
        if plan.is_trigger_entry:
            market_kwargs = {"market_on_trigger": True} if plan.entry_execution_mode == "trigger_market" else {}
            return client.place_trigger_limit_algo_order(
                credentials, config, order_plan,
                algo_cl_ord_id=client_id,
                stop_loss_algo_cl_ord_id=self._client_id(plan.plan_id, "stop_loss", revision=0),
                include_attached_protection=True,
                trigger_price=plan.entry_price,
                **market_kwargs,
            )
        submit = client.place_market_order if plan.entry_execution_mode == "market" else client.place_limit_order
        return submit(
            credentials,
            config,
            order_plan,
            cl_ord_id=client_id,
            stop_loss_algo_cl_ord_id=self._client_id(plan.plan_id, "stop_loss", revision=0),
            include_attached_protection=True,
        )

    def _pending_protection_link(self, *, plan: RRTradePlan, role: str, size: Decimal) -> RRTradeOrderLink:
        trigger_price = plan.stop_loss_price if role == "stop_loss" else plan.take_profit_price
        return RRTradeOrderLink(
            role=role,
            channel="algo",
            client_id=self._client_id(plan.plan_id, role, revision=0),
            state="pending_entry_fill",
            size=size,
            trigger_price=trigger_price,
        )

    def _extract_attached_protection_links(
        self,
        entry: RRTradeLedgerEntry,
        *,
        exchange_status: OkxOrderStatus,
    ) -> RRTradeLedgerEntry:
        raw = exchange_status.raw if isinstance(exchange_status.raw, dict) else {}
        attached = raw.get("attachAlgoOrds", [])
        if not isinstance(attached, list):
            return entry
        stop_link = entry.stop_loss_order
        take_profit_link = entry.take_profit_order
        for item in attached:
            if not isinstance(item, dict):
                continue
            algo_id = str(item.get("algoId") or item.get("slAlgoId") or "").strip()
            sl_trigger = _as_decimal(item.get("slTriggerPx"))
            tp_trigger = _as_decimal(item.get("tpTriggerPx"))
            if stop_link is not None and (algo_id or sl_trigger is not None):
                stop_link = replace(
                    stop_link,
                    algo_id=algo_id or stop_link.algo_id,
                    state="live" if algo_id else stop_link.state,
                    trigger_price=sl_trigger or stop_link.trigger_price,
                )
            if take_profit_link is not None and tp_trigger is not None:
                take_profit_link = replace(
                    take_profit_link,
                    state="live" if algo_id else take_profit_link.state,
                    trigger_price=tp_trigger,
                )
        return replace(entry, stop_loss_order=stop_link, take_profit_order=take_profit_link)

    def _apply_stop_management(self, *, client: Any, credentials: Any, entry: RRTradeLedgerEntry) -> RRTradeLedgerEntry:
        trigger_price = entry.plan.management_trigger_price
        if trigger_price is None or entry.plan.management_mode == "fixed_tp":
            return entry
        current_price = client.get_trigger_price(
            entry.plan.inst_id,
            entry.plan.trigger_price_type,
            environment=entry.plan.environment,
        )
        entry = self._refresh_favorable_history(client=client, entry=entry)
        favorable = entry.favorable_price
        if favorable is None:
            favorable = current_price
        elif entry.plan.direction == "long":
            favorable = max(favorable, current_price)
        else:
            favorable = min(favorable, current_price)
        if favorable != entry.favorable_price:
            entry = replace(entry, favorable_price=favorable, updated_at=_utc_now())
        trigger_hit = favorable >= trigger_price if entry.plan.direction == "long" else favorable <= trigger_price
        if not trigger_hit:
            return entry
        stop_link = entry.stop_loss_order
        if stop_link is None or not stop_link.algo_id:
            return self._with_event(
                entry,
                status="manual_review",
                kind="missing_stop_algo_id",
                message="Break-even trigger reached but the attached stop-loss algo identifier is unavailable",
            )
        risk_distance = abs(entry.plan.entry_price - entry.plan.stop_loss_price)
        if risk_distance <= 0:
            return self._with_event(
                entry,
                status="manual_review",
                kind="invalid_risk_distance",
                message="Cannot apply stop management because RR risk distance is invalid",
            )
        progress_r = (
            (favorable - entry.plan.entry_price) / risk_distance
            if entry.plan.direction == "long"
            else (entry.plan.entry_price - favorable) / risk_distance
        )
        completed_r = int(progress_r.to_integral_value(rounding=ROUND_FLOOR))
        trigger_r = int(
            ((trigger_price - entry.plan.entry_price) / risk_distance).copy_abs().to_integral_value(rounding=ROUND_FLOOR)
        )
        locked_r = 0 if completed_r <= trigger_r else completed_r - 1
        fee_offset = abs(entry.plan.entry_price) * max(entry.plan.round_trip_fee_rate, Decimal("0"))
        target_stop = (
            entry.plan.entry_price + (risk_distance * Decimal(locked_r)) + fee_offset
            if entry.plan.direction == "long"
            else entry.plan.entry_price - (risk_distance * Decimal(locked_r)) - fee_offset
        )
        if entry.plan.instrument_tick_size > 0:
            target_stop = snap_to_increment(target_stop, entry.plan.instrument_tick_size, "nearest")
        current_stop = stop_link.trigger_price
        if current_stop is not None:
            if entry.plan.direction == "long" and current_stop >= target_stop:
                return entry
            if entry.plan.direction == "short" and current_stop <= target_stop:
                return entry

        positions = client.get_positions(
            credentials,
            environment=entry.plan.environment,
            inst_type="SWAP",
            prefer_cache=False,
        )
        position_exists = any(
            str(getattr(position, "inst_id", "") or "").strip().upper() == entry.plan.inst_id.upper()
            and _position_matches_direction(position, entry.plan.direction)
            for position in positions
        )
        if not position_exists:
            return self._with_event(
                entry,
                status="manual_review",
                kind="position_missing_before_stop_amend",
                message="Stop management trigger reached but the matching live position could not be confirmed",
            )

        latest_price = client.get_trigger_price(
            entry.plan.inst_id,
            entry.plan.trigger_price_type,
            environment=entry.plan.environment,
        )
        candidate_is_safe = (
            target_stop < latest_price
            if entry.plan.direction == "long"
            else target_stop > latest_price
        )
        if not candidate_is_safe:
            message = (
                f"Stop amendment deferred: current price {latest_price} does not allow the "
                f"historically triggered candidate stop {target_stop}"
            )
            if entry.events and entry.events[-1].kind == "stop_amend_candidate_deferred" and entry.events[-1].message == message:
                return entry
            return self._with_event(entry, status=entry.status, kind="stop_amend_candidate_deferred", message=message)

        client.amend_algo_order(
            credentials,
            environment=entry.plan.environment,
            inst_id=entry.plan.inst_id,
            algo_id=stop_link.algo_id,
            algo_cl_ord_id=stop_link.client_id or None,
            req_id=self._client_id(entry.entry_id, "amend", revision=len(entry.events) + 1),
            new_stop_loss_trigger_price=target_stop,
            new_stop_loss_trigger_price_type=entry.plan.trigger_price_type,
        )
        confirmed_algo = client.get_order_algo(
            credentials,
            environment=entry.plan.environment,
            inst_id=entry.plan.inst_id,
            algo_id=stop_link.algo_id or None,
            algo_cl_ord_id=stop_link.client_id or None,
        )
        confirmed_price = _parse_optional_decimal((confirmed_algo or {}).get("slTriggerPx"))
        confirmed_type = str((confirmed_algo or {}).get("slTriggerPxType") or "").strip().lower()
        confirmed_state = str((confirmed_algo or {}).get("state") or "").strip().lower()
        if (
            confirmed_algo is None
            or confirmed_state != "live"
            or confirmed_price != target_stop
            or confirmed_type != entry.plan.trigger_price_type.lower()
        ):
            return self._with_event(
                entry,
                status="manual_review",
                kind="stop_amend_unconfirmed",
                message=(
                    f"Stop amendment response was not confirmed by the exchange; requested {target_stop}, "
                    f"observed {confirmed_price} ({confirmed_type or 'unknown'}, {confirmed_state or 'missing'})"
                ),
            )
        is_break_even = locked_r == 0
        updated = self._with_event(
            entry,
            status="protected_break_even" if is_break_even else "protected_trailing",
            kind="stop_moved_to_break_even" if is_break_even else "stop_moved_trailing",
            message=(
                f"Moved stop loss to break-even at {target_stop}"
                if is_break_even
                else f"Moved stop loss to lock {locked_r}R at {target_stop}"
            ),
        )
        return replace(
            updated,
            stop_loss_order=replace(stop_link, state="live", trigger_price=target_stop),
        )

    def _refresh_favorable_history(self, *, client: Any, entry: RRTradeLedgerEntry) -> RRTradeLedgerEntry:
        """Recover favorable trigger-source extremes after the actual first fill."""
        if entry.entry_filled_at is None:
            now_ms = int(_utc_now().timestamp() * 1000)
            return self._history_event_once(
                entry,
                "rr_history_fill_time_unavailable",
                "RR 历史保护补查暂不可用：交易所成交时间未知；继续使用实时触发监控。",
                scan_bucket=now_ms // _MINUTE_MS,
            )
        now = _utc_now()
        now_ms = int(now.timestamp() * 1000)
        entry_ms = int(entry.entry_filled_at.timestamp() * 1000)
        if entry_ms <= 0 or entry_ms > now_ms:
            return self._history_event_once(
                entry,
                "rr_history_invalid_fill_time",
                "RR 历史保护补查缺少有效成交时间；继续使用实时触发监控。",
                scan_bucket=now_ms // _MINUTE_MS,
            )

        scan_bucket = now_ms // _MINUTE_MS
        if entry.history_scan_bucket == scan_bucket:
            return entry
        first_full_minute = (entry_ms + _MINUTE_MS - 1) // _MINUTE_MS * _MINUTE_MS
        entry_hour = entry_ms // _HOUR_MS * _HOUR_MS
        current_hour = now_ms // _HOUR_MS * _HOUR_MS
        cutoff_minute = now_ms // _MINUTE_MS * _MINUTE_MS
        favorable = entry.favorable_price or entry.plan.entry_price
        hour_cursor = entry.history_hour_cursor_ts
        minute_cursor = entry.history_minute_cursor_ts

        try:
            # Completed full-hour candles cover downtime efficiently. Keep a two-hour
            # overlap so late-confirmed/revised candles are reconsidered.
            start_hour = entry_hour + _HOUR_MS
            if hour_cursor is not None:
                start_hour = max(start_hour, hour_cursor - 2 * _HOUR_MS)
            hourly = self._load_rr_history_range(
                client=client,
                entry=entry,
                bar="1H",
                start_ts=start_hour,
                end_ts=current_hour - _HOUR_MS,
            )
            expected_hours = list(range(start_hour, current_hour, _HOUR_MS))
            hour_by_ts = {candle.ts: candle for candle in hourly if candle.confirmed}
            for ts in expected_hours:
                candle = hour_by_ts.get(ts)
                if candle is None:
                    continue
                extreme = candle.high if entry.plan.direction == "long" else candle.low
                favorable = max(favorable, extreme) if entry.plan.direction == "long" else min(favorable, extreme)
            if expected_hours and any(ts not in hour_by_ts for ts in expected_hours):
                raise RuntimeError("RR 小时触发价历史不连续或尚未确认，保留现有止损并重试")
            if expected_hours:
                hour_cursor = expected_hours[-1]

            # Minute data resolves the entry hour and the current unfinished hour;
            # the minute containing the first fill is deliberately excluded.
            recent_minutes = self._rr_history_candle_page(client, entry, "1m", before_ts=None, limit=300)
            minute_rows: dict[int, Candle] = {item.ts: item for item in recent_minutes}
            if entry_hour < current_hour and first_full_minute < entry_hour + _HOUR_MS:
                entry_hour_rows = self._rr_history_candle_page(
                    client,
                    entry,
                    "1m",
                    before_ts=entry_hour + _HOUR_MS,
                    limit=100,
                )
                minute_rows.update((item.ts, item) for item in entry_hour_rows)

            confirmed_minutes = {
                item.ts for item in minute_rows.values() if item.confirmed
            }
            eligible_minute = [
                candle
                for candle in minute_rows.values()
                if candle.confirmed
                and first_full_minute <= candle.ts < cutoff_minute
                and (
                    candle.ts < entry_hour + _HOUR_MS
                    or candle.ts >= current_hour
                    or (minute_cursor is not None and candle.ts > minute_cursor - 5 * _MINUTE_MS)
                )
            ]
            for candle in eligible_minute:
                extreme = candle.high if entry.plan.direction == "long" else candle.low
                favorable = max(favorable, extreme) if entry.plan.direction == "long" else min(favorable, extreme)

            entry_hour_end = min(entry_hour + _HOUR_MS, current_hour)
            entry_hour_expected = range(first_full_minute, entry_hour_end, _MINUTE_MS)
            current_hour_expected = range(current_hour, cutoff_minute, _MINUTE_MS)
            if any(ts not in confirmed_minutes for ts in entry_hour_expected):
                raise RuntimeError("RR 入场小时分钟触发价历史不连续或尚未确认，保留现有止损并重试")
            if any(ts not in confirmed_minutes for ts in current_hour_expected):
                raise RuntimeError("RR 当前小时分钟触发价历史不连续或尚未确认，保留现有止损并重试")

            # Advance the minute cursor only through a contiguous run in the current
            # hour. Older complete hours are covered by the hourly cursor above.
            minute_cursor = self._advance_rr_minute_cursor(
                minute_rows.values(),
                start_ts=max(first_full_minute, current_hour),
                previous_cursor=minute_cursor,
                cutoff_ts=cutoff_minute,
            )
            refreshed = replace(
                entry,
                favorable_price=favorable,
                history_hour_cursor_ts=hour_cursor,
                history_minute_cursor_ts=minute_cursor,
                history_scan_bucket=scan_bucket,
                updated_at=now,
            )
            if (
                any(item.kind == "rr_history_catchup_failed" for item in entry.events)
                and (not entry.events or entry.events[-1].kind != "rr_history_catchup_restored")
            ):
                return self._with_event(
                    refreshed,
                    status=refreshed.status,
                    kind="rr_history_catchup_restored",
                    message="RR 历史触发价补查已恢复，按成交后同源行情更新有利极值。",
                )
            return refreshed
        except Exception as exc:
            failed = replace(
                entry,
                favorable_price=favorable,
                history_scan_bucket=scan_bucket,
                updated_at=now,
            )
            return self._history_event_once(
                failed,
                "rr_history_catchup_failed",
                f"RR 历史触发价补查失败，保留现有止损并继续实时监控/重试：{exc}",
                scan_bucket=scan_bucket,
            )

    def _load_rr_history_range(
        self,
        *,
        client: Any,
        entry: RRTradeLedgerEntry,
        bar: str,
        start_ts: int,
        end_ts: int,
    ) -> list[Candle]:
        if start_ts > end_ts:
            return []
        page = self._rr_history_candle_page(client, entry, bar, before_ts=None, limit=300)
        collected = {item.ts: item for item in page}
        while page and min(item.ts for item in page) > start_ts:
            oldest = min(item.ts for item in page)
            older = self._rr_history_candle_page(client, entry, bar, before_ts=oldest, limit=300)
            if not older or min(item.ts for item in older) >= oldest:
                break
            collected.update((item.ts, item) for item in older)
            page = older
        return sorted(
            (item for item in collected.values() if start_ts <= item.ts <= end_ts),
            key=lambda item: item.ts,
        )

    @staticmethod
    def _rr_history_candle_page(
        client: Any,
        entry: RRTradeLedgerEntry,
        bar: str,
        *,
        before_ts: int | None,
        limit: int,
    ) -> list[Candle]:
        source = entry.plan.trigger_price_type
        if source == "mark":
            method_name = "get_mark_price_candles" if before_ts is None else "get_mark_price_candles_history_before"
            args = (entry.plan.inst_id, bar, limit) if before_ts is None else (entry.plan.inst_id, bar, before_ts, limit)
        elif source == "index":
            index_inst_id = "-".join(entry.plan.inst_id.upper().split("-")[:2])
            method_name = "get_index_price_candles" if before_ts is None else "get_index_price_candles_before"
            args = (index_inst_id, bar, limit) if before_ts is None else (index_inst_id, bar, before_ts, limit)
        else:
            method_name = "get_candles" if before_ts is None else "get_candles_history_before"
            args = (entry.plan.inst_id, bar, limit) if before_ts is None else (entry.plan.inst_id, bar, before_ts, limit)
        method = getattr(client, method_name, None)
        if not callable(method):
            raise RuntimeError(f"RR trigger source {source} has no {bar} history API")
        return list(method(*args))

    @staticmethod
    def _advance_rr_minute_cursor(
        candles: Any,
        *,
        start_ts: int,
        previous_cursor: int | None,
        cutoff_ts: int,
    ) -> int | None:
        rows = {
            item.ts: item
            for item in candles
            if start_ts <= item.ts < cutoff_ts
        }
        cursor = previous_cursor if previous_cursor is not None and previous_cursor >= start_ts - _MINUTE_MS else start_ts - _MINUTE_MS
        while cursor + _MINUTE_MS in rows and rows[cursor + _MINUTE_MS].confirmed:
            cursor += _MINUTE_MS
        return cursor if cursor >= start_ts else previous_cursor

    @staticmethod
    def _history_event_once(
        entry: RRTradeLedgerEntry,
        kind: str,
        message: str,
        *,
        scan_bucket: int,
    ) -> RRTradeLedgerEntry:
        if entry.events and entry.events[-1].kind == kind:
            return replace(entry, history_scan_bucket=scan_bucket)
        return RRTradeExecutionService()._with_event(
            entry,
            status=entry.status,
            kind=kind,
            message=message,
        )

    def _ensure_protection_links(self, entry: RRTradeLedgerEntry) -> RRTradeLedgerEntry:
        size = entry.filled_size if entry.filled_size > 0 else entry.plan.sizing.contract_size
        return replace(
            entry,
            stop_loss_order=entry.stop_loss_order or self._pending_protection_link(plan=entry.plan, role="stop_loss", size=size),
            take_profit_order=entry.take_profit_order or self._pending_protection_link(plan=entry.plan, role="take_profit", size=size),
        )

    def _fill_sizes(self, *, entry: RRTradeLedgerEntry, exchange_status: OkxOrderStatus) -> tuple[Decimal, Decimal]:
        total = exchange_status.size or entry.entry_order.size or entry.plan.sizing.contract_size  # type: ignore[union-attr]
        filled = exchange_status.filled_size or Decimal("0")
        filled = max(filled, Decimal("0"))
        return filled, max(total - filled, Decimal("0"))

    @staticmethod
    def _first_fill_time(*, client: Any, credentials: Any, entry: RRTradeLedgerEntry, filled_size: Decimal) -> datetime | None:
        if filled_size <= 0 or entry.entry_order is None:
            return None
        get_order_fills = getattr(client, "get_order_fill_history", None)
        if not callable(get_order_fills):
            return None
        try:
            fills = get_order_fills(
                credentials,
                environment=entry.plan.environment,
                inst_id=entry.plan.inst_id,
                order_id=entry.entry_order.order_id,
            )
        except Exception:
            # Keep realtime protection reconciliation running when history is unavailable.
            return None
        timestamps = [int(fill.fill_time) for fill in fills if getattr(fill, "fill_time", None)]
        if not timestamps:
            return None
        try:
            return datetime.fromtimestamp(min(timestamps) / 1000, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None

    def _with_event(
        self,
        entry: RRTradeLedgerEntry,
        *,
        status: str,
        kind: str,
        message: str,
        filled_size: Decimal | None = None,
        remaining_size: Decimal | None = None,
        entry_order: RRTradeOrderLink | None = None,
        entry_filled_at: datetime | None = None,
    ) -> RRTradeLedgerEntry:
        return replace(
            entry,
            status=status,
            entry_order=entry_order if entry_order is not None else entry.entry_order,
            filled_size=entry.filled_size if filled_size is None else filled_size,
            remaining_size=entry.remaining_size if remaining_size is None else remaining_size,
            entry_filled_at=entry.entry_filled_at if entry_filled_at is None else entry_filled_at,
            events=(*entry.events, self._event(kind, message)),
            updated_at=_utc_now(),
        )

    @staticmethod
    def _client_id(entry_id: str, role: str, *, revision: int) -> str:
        raw = f"{entry_id}|{role}|{revision}".encode("utf-8")
        role_token = "".join(char for char in role.lower() if char.isascii() and char.isalnum())[:3] or "ord"
        return with_custom_order_id_prefix(f"rr{role_token}{sha1(raw).hexdigest()[:24]}")

    @staticmethod
    def _event(kind: str, message: str) -> RRTradeEvent:
        return RRTradeEvent(occurred_at=_utc_now(), kind=kind, message=message)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _as_decimal(value: object) -> Decimal | None:
    try:
        parsed = Decimal(str(value or "").strip())
    except Exception:
        return None
    return parsed if parsed > 0 else None
