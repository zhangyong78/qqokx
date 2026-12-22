from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import socket
from typing import Callable, Mapping

from okx_quant.flash_earn_reminder.models import AppConfig, AppState
from okx_quant.flash_earn_reminder.rules import build_alerts, _build_state_key, _current_slot_hour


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
        campaign_identities=dict(payload.get("campaign_identities", {})) if isinstance(payload.get("campaign_identities", {}), Mapping) else {},
    )


def dump_opportunity_state(state: AppState) -> dict[str, object]:
    return {
        "last_alert_times": state.last_alert_times,
        "campaign_first_seen_times": state.campaign_first_seen_times,
        "campaign_expected_start_times": state.campaign_expected_start_times,
        "muted_campaign_ids": state.muted_campaign_ids,
        "convertible_bond_alert_slots": state.convertible_bond_alert_slots,
        "campaign_identities": state.campaign_identities,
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
    try:
        machine = socket.gethostname().strip() or "未知机器"
    except OSError:
        machine = "未知机器"

    def send_with_machine(subject: str, body: str) -> bool:
        return bool(send_email(subject, f"{body.rstrip()}\n\n发送机器：{machine}"))

    if flash_enabled:
        before = dict(state.last_alert_times)
        try:
            from okx_quant.flash_earn_reminder.okx_client import fetch_campaigns

            campaigns = fetch_campaigns(DEFAULT_FLASH_EARN_URL)
            campaigns = _reconcile_campaign_identities(campaigns, state)
            alerts = build_alerts(campaigns, AppConfig(), state, checked_at)
            lines.append(f"闪赚：读取到 {len(campaigns)} 项活动，产生 {len(alerts)} 条到期提醒")
            grouped_alerts = {}
            for event in alerts:
                grouped_alerts.setdefault(event.campaign.campaign_id, []).append(event)
            for events in grouped_alerts.values():
                event = events[0]
                body = "\n".join(item.message for item in events)
                body += f"\n活动状态：{event.campaign.status_text or '未知'}\n奖励：{event.campaign.reward_text or '-'}\n活动页面：{event.campaign.source_url}"
                try:
                    sent = send_with_machine(f"[QQOKX] 交易机会邮件提醒 | {event.title}", body)
                except Exception:
                    sent = False
                if sent:
                    lines.append(f"闪赚：{event.campaign.name} | {', '.join(item.reason for item in events)} | 邮件已发送")
                else:
                    campaign = event.campaign
                    expected_start = (checked_at + timedelta(seconds=campaign.countdown_seconds)
                                      if campaign.is_upcoming and campaign.countdown_seconds is not None else None)
                    expected_end = (checked_at + timedelta(seconds=campaign.countdown_seconds)
                                    if campaign.is_ongoing and campaign.countdown_seconds is not None else None)
                    for item in events:
                        key = _build_state_key(campaign.campaign_id, item.reason, checked_at,
                                               _current_slot_hour(checked_at, AppConfig().reminder_time_hours),
                                               expected_start, expected_end)
                        if key not in before:
                            state.last_alert_times.pop(key, None)
                        if item.reason == "first_seen":
                            state.campaign_first_seen_times.pop(campaign.campaign_id, None)
                    lines.append(f"闪赚：{campaign.name} | 邮件发送失败，下次检查重试")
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
                    sent = send_with_machine(f"[QQOKX] 交易机会邮件提醒 | {notification.title}", notification.message)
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


def _reconcile_campaign_identities(campaigns, state: AppState):
    """Prefer a dated announcement when both sources describe one activity."""
    from okx_quant.flash_earn_reminder.okx_client import _campaign_id

    grouped = {}
    for campaign in campaigns:
        key = f"{campaign.name.strip().casefold()}|{campaign.reward_text.replace(',', '').strip().casefold()}"
        grouped.setdefault(key, []).append(campaign)
    result = []
    for key, items in grouped.items():
        official = next((item for item in items if "/help/" in item.source_url), None)
        chosen = official or items[0]
        previous = state.campaign_identities.get(key, "")
        old_id = previous.removeprefix("announcement:").removeprefix("product:")
        if official:
            canonical = official.campaign_id
            # Do not merge two dated announcements that happen to use the
            # same token and reward amount.
            migrate_previous = not previous.startswith("announcement:") or old_id == canonical
            state.campaign_identities[key] = f"announcement:{canonical}"
        else:
            canonical = old_id or chosen.campaign_id
            migrate_previous = True
            state.campaign_identities[key] = previous or f"product:{canonical}"
        aliases = {item.campaign_id for item in items}
        if migrate_previous:
            aliases.add(old_id)
            aliases.update(_campaign_id(name=chosen.name, reward_text=chosen.reward_text, countdown_label=label)
                           for label in ("结束倒计时", "活动即将开始"))
        for alias in aliases - {"", canonical}:
            for values in (state.campaign_first_seen_times, state.campaign_expected_start_times):
                if alias in values:
                    values.setdefault(canonical, values[alias])
            for old_key, value in tuple(state.last_alert_times.items()):
                if old_key.startswith(alias + "|"):
                    state.last_alert_times.setdefault(canonical + old_key[len(alias):], value)
            if alias in state.muted_campaign_ids and canonical not in state.muted_campaign_ids:
                state.muted_campaign_ids.append(canonical)
        chosen.campaign_id = canonical
        result.append(chosen)
    return result
