from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import Callable, Mapping

from okx_quant.flash_earn_reminder.models import AppConfig, AppState
from okx_quant.flash_earn_reminder.rules import build_alerts


DEFAULT_FLASH_EARN_URL = "https://www.okx.com/zh-hans/flash-earn/stake-to-earn?from-page=trade"


def load_opportunity_state(value: object) -> AppState:
    if isinstance(value, AppState):
        return deepcopy(value)
    payload = value if isinstance(value, Mapping) else {}
    slots = payload.get("convertible_bond_alert_slots", {})
    normalized_slots = {}
    if isinstance(slots, Mapping):
        for day, raw_slots in slots.items():
            if isinstance(raw_slots, (list, tuple, set)):
                valid = sorted({int(slot) for slot in raw_slots if str(slot).isdigit() and int(slot) in (10, 14)})
                if valid:
                    normalized_slots[str(day)] = valid
    return AppState(
        last_alert_times=dict(payload.get("last_alert_times", {})) if isinstance(payload.get("last_alert_times", {}), Mapping) else {},
        campaign_first_seen_times=dict(payload.get("campaign_first_seen_times", {})) if isinstance(payload.get("campaign_first_seen_times", {}), Mapping) else {},
        campaign_expected_start_times=dict(payload.get("campaign_expected_start_times", {})) if isinstance(payload.get("campaign_expected_start_times", {}), Mapping) else {},
        muted_campaign_ids=[str(item) for item in payload.get("muted_campaign_ids", []) if str(item)] if isinstance(payload.get("muted_campaign_ids", []), list) else [],
        convertible_bond_alert_slots=normalized_slots,
    )


def dump_opportunity_state(state: AppState) -> dict[str, object]:
    return {
        "last_alert_times": state.last_alert_times,
        "campaign_first_seen_times": state.campaign_first_seen_times,
        "campaign_expected_start_times": state.campaign_expected_start_times,
        "muted_campaign_ids": state.muted_campaign_ids,
        "convertible_bond_alert_slots": state.convertible_bond_alert_slots,
    }


def check_market_opportunities(
    state_value: object,
    send_email: Callable[[str, str], bool],
    *,
    recipient: str,
    flash_enabled: bool,
    convertible_bond_enabled: bool,
    now: datetime | None = None,
) -> tuple[dict[str, object], list[str]]:
    """Fetch OKX Flash Earn and today's convertible bond subscriptions, then send due emails."""
    state = load_opportunity_state(state_value)
    shanghai = timezone(timedelta(hours=8))
    checked_at = now or datetime.now(shanghai).replace(tzinfo=None)
    lines: list[str] = []

    if flash_enabled:
        before = set(state.last_alert_times)
        try:
            from okx_quant.flash_earn_reminder.okx_client import fetch_campaigns

            campaigns = fetch_campaigns(DEFAULT_FLASH_EARN_URL)
            alerts = build_alerts(campaigns, AppConfig(), state, checked_at)
            lines.append(f"闪赚：读取到 {len(campaigns)} 项活动，产生 {len(alerts)} 条到期提醒")
            for event in alerts:
                body = f"{event.message}\n活动状态：{event.campaign.status_text or '未知'}\n奖励：{event.campaign.reward_text or '-'}\n活动页面：{event.campaign.source_url}"
                try:
                    sent = bool(send_email(f"[QQOKX] 交易机会邮件提醒 | {event.title}", body))
                except Exception:
                    sent = False
                if sent:
                    lines.append(f"闪赚：{event.campaign.name} | {event.reason} | 邮件已发送")
                else:
                    for key in tuple(state.last_alert_times):
                        if key not in before and key.startswith(f"{event.campaign.campaign_id}|{event.reason}"):
                            state.last_alert_times.pop(key, None)
                    if event.reason == "first_seen":
                        state.campaign_first_seen_times.pop(event.campaign.campaign_id, None)
                    lines.append(f"闪赚：{event.campaign.name} | {event.reason} | 邮件发送失败，下次检查重试")
        except Exception as exc:
            lines.append(f"闪赚：数据读取失败，未改变提醒状态：{exc}")
    else:
        lines.append("闪赚：已关闭")

    if convertible_bond_enabled:
        previous_slots = deepcopy(state.convertible_bond_alert_slots)
        try:
            from okx_quant.flash_earn_reminder.convertible_bond_client import fetch_convertible_bond_subscriptions
            from okx_quant.flash_earn_reminder.convertible_bond_rules import build_convertible_bond_notification

            subscriptions = fetch_convertible_bond_subscriptions(checked_at.date())
            notification = build_convertible_bond_notification(subscriptions, state, checked_at)
            lines.append(f"可转债：今日读取到 {len(subscriptions)} 只申购")
            if notification is not None:
                try:
                    sent = bool(send_email(f"[QQOKX] 交易机会邮件提醒 | {notification.title}", notification.message))
                except Exception:
                    sent = False
                if sent:
                    lines.append(f"可转债：{notification.message.splitlines()[0]} | 邮件已发送")
                else:
                    state.convertible_bond_alert_slots = previous_slots
                    lines.append("可转债：邮件发送失败，下次检查重试")
        except Exception as exc:
            state.convertible_bond_alert_slots = previous_slots
            lines.append(f"可转债：数据读取失败，未改变提醒状态：{exc}")
    else:
        lines.append("可转债：已关闭")

    return dump_opportunity_state(state), lines
