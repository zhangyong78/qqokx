from __future__ import annotations

import time
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Callable, Mapping


DEFAULT_SPOT_PAIRS = ("OKSOL-SOL", "BETH-ETH")
DEFAULT_PRICE_THRESHOLD = "0.9980"
REPEAT_INTERVAL_SECONDS = 1800


def parse_price_threshold(value: object) -> Decimal:
    """Parse a non-negative price threshold without losing decimal precision."""
    raw = str(value).strip()
    if not raw:
        return Decimal(0)
    try:
        threshold = Decimal(raw)
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError("触发价必须是非负有效数字") from exc
    if not threshold.is_finite() or threshold < 0:
        raise ValueError("触发价必须是非负有效数字")
    return threshold


@dataclass(frozen=True)
class PriceAlertRule:
    inst_id: str
    threshold: Decimal
    enabled: bool = True


@dataclass(frozen=True)
class PriceAlertEvent:
    inst_id: str
    price: Decimal
    threshold: Decimal
    first_breached: bool


def merge_price_cooldown_state(
    existing: Mapping[str, float],
    price_state: Mapping[str, float],
    *,
    replace_price_state: bool,
) -> dict[str, float]:
    """Merge price cooldowns without losing them during debt-only checks."""
    if not replace_price_state:
        return dict(existing)
    merged = {key: value for key, value in existing.items() if not key.startswith("price:")}
    merged.update({f"price:{key}": value for key, value in price_state.items()})
    return merged


def _price(value: object) -> Decimal | None:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return result if result.is_finite() and result > 0 else None


def evaluate_price_alerts(
    rules: tuple[PriceAlertRule, ...],
    prices: Mapping[str, object],
    sent_at: Mapping[str, float],
    *,
    now: float | None = None,
) -> tuple[tuple[PriceAlertEvent, ...], dict[str, float], dict[str, str]]:
    """Evaluate low-price alerts. Missing/invalid quotes preserve prior state."""
    current = time.time() if now is None else float(now)
    next_sent = dict(sent_at)
    events: list[PriceAlertEvent] = []
    status: dict[str, str] = {}
    for rule in rules:
        inst_id = rule.inst_id.strip().upper()
        if not inst_id or not rule.enabled:
            next_sent.pop(inst_id, None)
            continue
        threshold = _price(rule.threshold)
        price = _price(prices.get(inst_id))
        if threshold is None:
            status[inst_id] = "触发价无效"
            continue
        if price is None:
            status[inst_id] = "报价未知，保留提醒状态并等待重试"
            continue
        if price > threshold:
            next_sent.pop(inst_id, None)
            status[inst_id] = f"正常：{price} > {threshold}"
            continue
        previous = next_sent.get(inst_id)
        if previous is None or current - float(previous) >= REPEAT_INTERVAL_SECONDS:
            events.append(PriceAlertEvent(inst_id, price, threshold, previous is None))
            next_sent[inst_id] = current
            status[inst_id] = f"已触发：{price} <= {threshold}"
        else:
            status[inst_id] = f"低于触发价：{price} <= {threshold}，冷却中"
    return tuple(events), next_sent, status


def send_price_alerts(
    rules: tuple[PriceAlertRule, ...],
    prices: Mapping[str, object],
    sent_at: Mapping[str, float],
    send_email: Callable[[str, str], bool],
    *,
    now: float | None = None,
) -> tuple[dict[str, float], dict[str, str]]:
    """Only persist a cooldown after email succeeds; failed sends retry next check."""
    events, candidate_state, status = evaluate_price_alerts(rules, prices, sent_at, now=now)
    committed = {key: value for key, value in sent_at.items() if key in candidate_state}
    for event in events:
        subject = f"[QQOKX] 交易机会邮件提醒 | 价格触发 {event.inst_id}"
        body = (
            f"交易对：{event.inst_id}\n当前最新成交价：{event.price}\n"
            f"触发条件：价格低于或等于 {event.threshold}\n"
            f"本次为{'首次触发' if event.first_breached else '持续低价提醒'}。"
        )
        try:
            ok = bool(send_email(subject, body))
        except Exception:
            ok = False
        if ok:
            committed[event.inst_id] = candidate_state[event.inst_id]
            status[event.inst_id] += " | 邮件已发送"
        else:
            status[event.inst_id] += " | 邮件发送失败，下一轮重试"
    for rule in rules:
        inst_id = rule.inst_id.strip().upper()
        if inst_id not in status and inst_id in candidate_state:
            committed[inst_id] = candidate_state[inst_id]
    return committed, status
