from __future__ import annotations

from typing import Literal

from okx_quant.strategy_catalog import (
    STRATEGY_BTC_EMA55_SLOPE_SHORT_ID,
    STRATEGY_BODY_RETEST_SHORT_ID,
    STRATEGY_DYNAMIC_LONG_ID,
    STRATEGY_EMA55_SLOPE_SHORT_ID,
    STRATEGY_TRIPLE_EMA_LONG_ID,
    STRATEGY_TRIPLE_EMA_SHORT_ID,
    STRATEGY_XZZB_WEEKLY_B_ID,
)


PageScope = Literal["launcher", "backtest"]


_DYNAMIC_LONG_4COIN_DEFAULTS: dict[str, dict[str, object]] = {
    "BTC-USDT-SWAP": {
        "bar": "1H",
        "ema_type": "ema",
        "ema_period": 21,
        "trend_ema_type": "ema",
        "trend_ema_period": 55,
        "atr_period": 10,
        "atr_stop_multiplier": "2",
        "atr_take_multiplier": "2",
        "entry_reference_ema_type": "ema",
        "entry_reference_ema_period": 55,
        "take_profit_mode": "dynamic",
        "max_entries_per_trend": 1,
        "dynamic_two_r_break_even": True,
        "dynamic_break_even_trigger_r": 1,
        "dynamic_fee_offset_enabled": True,
        "dynamic_protection_rules": (
            {
                "trigger_r": 1,
                "action": "break_even",
                "lock_r": None,
                "trail_mode": "none",
                "trail_every_r": None,
                "trail_add_r": None,
            },
            {
                "trigger_r": 4,
                "action": "lock_profit",
                "lock_r": 1,
                "trail_mode": "step",
                "trail_every_r": 1,
                "trail_add_r": 1,
            },
            {
                "trigger_r": 11,
                "action": "lock_profit",
                "lock_r": 10,
                "trail_mode": "step",
                "trail_every_r": 1,
                "trail_add_r": 1,
            },
        ),
        "ema55_slope_lock_profit_trigger_r": 4,
        "dynamic_first_lock_r": 1,
        "dynamic_trailing_step_r": 1,
        "trend_ema_slope_filter_enabled": False,
        "time_stop_break_even_enabled": False,
        "time_stop_break_even_bars": 0,
        "trend_ema_close_exit_after_trigger_r_enabled": False,
        "trend_ema_close_exit_after_trigger_r": 5,
        "startup_chase_window_seconds": 0,
    },
    "ETH-USDT-SWAP": {
        "bar": "1H",
        "ema_type": "ema",
        "ema_period": 21,
        "trend_ema_type": "ema",
        "trend_ema_period": 55,
        "atr_period": 10,
        "atr_stop_multiplier": "1.5",
        "atr_take_multiplier": "1.5",
        "entry_reference_ema_type": "ema",
        "entry_reference_ema_period": 55,
        "reentry_confirmation_enabled": True,
        "reentry_confirmation_min_sequence": 3,
        "reentry_confirmation_ma_type": "ema",
        "reentry_confirmation_ma_period": 21,
        "take_profit_mode": "dynamic",
        "max_entries_per_trend": 3,
        "dynamic_two_r_break_even": True,
        "dynamic_break_even_trigger_r": 1,
        "dynamic_fee_offset_enabled": True,
        "dynamic_protection_rules": (
            {
                "trigger_r": 1,
                "action": "break_even",
                "lock_r": None,
                "trail_mode": "none",
                "trail_every_r": None,
                "trail_add_r": None,
            },
            {
                "trigger_r": 4,
                "action": "lock_profit",
                "lock_r": 1,
                "trail_mode": "step",
                "trail_every_r": 1,
                "trail_add_r": 1,
            },
            {
                "trigger_r": 11,
                "action": "lock_profit",
                "lock_r": 10,
                "trail_mode": "step",
                "trail_every_r": 1,
                "trail_add_r": 1,
            },
        ),
        "ema55_slope_lock_profit_trigger_r": 4,
        "dynamic_first_lock_r": 1,
        "dynamic_trailing_step_r": 1,
        "trend_ema_slope_filter_enabled": True,
        "time_stop_break_even_enabled": False,
        "time_stop_break_even_bars": 0,
        "trend_ema_close_exit_after_trigger_r_enabled": False,
        "trend_ema_close_exit_after_trigger_r": 5,
        "risk_amount": "10",
        "startup_chase_window_seconds": 0,
    },
    "SOL-USDT-SWAP": {
        "bar": "1H",
        "ema_type": "ema",
        "ema_period": 21,
        "trend_ema_type": "ema",
        "trend_ema_period": 55,
        "atr_period": 10,
        "atr_stop_multiplier": "1",
        "atr_take_multiplier": "1",
        "entry_reference_ema_type": "ema",
        "entry_reference_ema_period": 13,
        "take_profit_mode": "dynamic",
        "max_entries_per_trend": 2,
        "dynamic_two_r_break_even": True,
        "dynamic_break_even_trigger_r": 3,
        "dynamic_fee_offset_enabled": True,
        "dynamic_protection_rules": (
            {
                "trigger_r": 3,
                "action": "break_even",
                "lock_r": None,
                "trail_mode": "none",
                "trail_every_r": None,
                "trail_add_r": None,
            },
            {
                "trigger_r": 5,
                "action": "lock_profit",
                "lock_r": 1,
                "trail_mode": "step",
                "trail_every_r": 1,
                "trail_add_r": 1,
            },
            {
                "trigger_r": 11,
                "action": "lock_profit",
                "lock_r": 10,
                "trail_mode": "step",
                "trail_every_r": 1,
                "trail_add_r": 1,
            },
        ),
        "ema55_slope_lock_profit_trigger_r": 5,
        "dynamic_first_lock_r": 1,
        "dynamic_trailing_step_r": 1,
        "trend_ema_slope_filter_enabled": False,
        "time_stop_break_even_enabled": False,
        "time_stop_break_even_bars": 0,
        "trend_ema_close_exit_after_trigger_r_enabled": False,
        "trend_ema_close_exit_after_trigger_r": 5,
        "startup_chase_window_seconds": 0,
    },
    "DOGE-USDT-SWAP": {
        "bar": "1H",
        "ema_type": "ema",
        "ema_period": 5,
        "trend_ema_type": "ema",
        "trend_ema_period": 13,
        "atr_period": 10,
        "atr_stop_multiplier": "1",
        "atr_take_multiplier": "1",
        "entry_reference_ema_type": "ema",
        "entry_reference_ema_period": 0,
        "take_profit_mode": "dynamic",
        "max_entries_per_trend": 2,
        "dynamic_two_r_break_even": True,
        "dynamic_break_even_trigger_r": 2,
        "dynamic_fee_offset_enabled": True,
        "dynamic_protection_rules": (
            {
                "trigger_r": 2,
                "action": "break_even",
                "lock_r": None,
                "trail_mode": "none",
                "trail_every_r": None,
                "trail_add_r": None,
            },
            {
                "trigger_r": 6,
                "action": "lock_profit",
                "lock_r": 1,
                "trail_mode": "step",
                "trail_every_r": 1,
                "trail_add_r": 1,
            },
            {
                "trigger_r": 11,
                "action": "lock_profit",
                "lock_r": 10,
                "trail_mode": "step",
                "trail_every_r": 1,
                "trail_add_r": 1,
            },
        ),
        "ema55_slope_lock_profit_trigger_r": 6,
        "dynamic_first_lock_r": 1,
        "dynamic_trailing_step_r": 1,
        "trend_ema_slope_filter_enabled": True,
        "time_stop_break_even_enabled": False,
        "time_stop_break_even_bars": 0,
        "trend_ema_close_exit_after_trigger_r_enabled": False,
        "trend_ema_close_exit_after_trigger_r": 5,
        "startup_chase_window_seconds": 0,
    },
}

_SLOPE_SHORT_SYMBOL_DEFAULTS: dict[str, dict[str, object]] = {
    "BTC-USDT-SWAP": {
        "bar": "1H",
        "ema_type": "ema",
        "ema_period": 55,
        "trend_ema_type": "ema",
        "trend_ema_period": 55,
        "atr_period": 14,
        "atr_stop_multiplier": "2",
        "atr_take_multiplier": "4",
        "atr_percentile_filter_max": "0.5",
        "take_profit_mode": "dynamic",
        "dynamic_two_r_break_even": True,
        "dynamic_break_even_trigger_r": 9,
        "dynamic_protection_rules": (
            {
                "trigger_r": 9,
                "action": "lock_profit",
                "lock_r": 8,
                "trail_mode": "step",
                "trail_every_r": 1,
                "trail_add_r": 1,
            },
        ),
        "dynamic_fee_offset_enabled": True,
        "ema55_slope_lock_profit_trigger_r": 9,
        "dynamic_first_lock_r": 8,
        "dynamic_trailing_step_r": 1,
        "ema55_slope_exit_enabled": True,
        "time_stop_break_even_enabled": False,
        "time_stop_break_even_bars": 0,
        "trend_ema_slope_filter_min_ratio": "-0.0005",
        "daily_filter_enabled": False,
        "daily_filter_boundary": "exchange",
        "daily_filter_mode": "disabled",
        "daily_filter_scope": "both",
        "daily_filter_ma_type": "ema",
        "daily_filter_period": 5,
        "risk_amount": "10",
    },
    "ETH-USDT-SWAP": {
        "bar": "1H",
        "ema_type": "ma",
        "ema_period": 61,
        "trend_ema_type": "ma",
        "trend_ema_period": 61,
        "atr_period": 11,
        "atr_stop_multiplier": "2",
        "atr_take_multiplier": "4",
        "atr_percentile_filter_max": "0.5",
        "take_profit_mode": "dynamic",
        "dynamic_two_r_break_even": True,
        "dynamic_break_even_trigger_r": 3,
        "dynamic_protection_rules": (
            {
                "trigger_r": 3,
                "action": "break_even",
                "lock_r": None,
                "trail_mode": "none",
                "trail_every_r": None,
                "trail_add_r": None,
            },
            {
                "trigger_r": 6,
                "action": "lock_profit",
                "lock_r": 5,
                "trail_mode": "step",
                "trail_every_r": 1,
                "trail_add_r": 1,
            },
        ),
        "ema55_slope_lock_profit_trigger_r": 6,
        "dynamic_fee_offset_enabled": True,
        "dynamic_first_lock_r": 5,
        "dynamic_trailing_step_r": 1,
        "ema55_slope_exit_enabled": True,
        "time_stop_break_even_enabled": False,
        "time_stop_break_even_bars": 0,
        "trend_ema_slope_filter_min_ratio": "-0.0005",
        "daily_filter_enabled": False,
        "daily_filter_boundary": "bjt_08",
        "daily_filter_mode": "disabled",
        "daily_filter_scope": "short_only",
        "daily_filter_ma_type": "ema",
        "daily_filter_period": 21,
        "risk_amount": "10",
    },
    "SOL-USDT-SWAP": {
        "bar": "1H",
        "ema_type": "ma",
        "ema_period": 20,
        "trend_ema_type": "ma",
        "trend_ema_period": 20,
        "atr_period": 15,
        "atr_stop_multiplier": "2",
        "atr_take_multiplier": "4",
        "atr_percentile_filter_max": "0.5",
        "take_profit_mode": "dynamic",
        "dynamic_two_r_break_even": True,
        "dynamic_break_even_trigger_r": 2,
        "dynamic_protection_rules": (
            {
                "trigger_r": 2,
                "action": "break_even",
                "lock_r": None,
                "trail_mode": "none",
                "trail_every_r": None,
                "trail_add_r": None,
            },
            {
                "trigger_r": 6,
                "action": "lock_profit",
                "lock_r": 5,
                "trail_mode": "step",
                "trail_every_r": 1,
                "trail_add_r": 1,
            },
        ),
        "ema55_slope_lock_profit_trigger_r": 6,
        "dynamic_first_lock_r": 5,
        "dynamic_trailing_step_r": 1,
        "dynamic_fee_offset_enabled": True,
        "ema55_slope_exit_enabled": True,
        "time_stop_break_even_enabled": False,
        "time_stop_break_even_bars": 10,
        "trend_ema_slope_filter_min_ratio": "-0.0005",
        "daily_filter_enabled": False,
        "daily_filter_boundary": "bjt_08",
        "daily_filter_mode": "disabled",
        "daily_filter_scope": "short_only",
        "daily_filter_ma_type": "ema",
        "daily_filter_period": 21,
        "risk_amount": "10",
    },
    "BNB-USDT-SWAP": {
        "bar": "1H",
        "ema_type": "ma",
        "ema_period": 34,
        "trend_ema_type": "ma",
        "trend_ema_period": 34,
        "atr_period": 14,
        "atr_stop_multiplier": "2",
        "atr_take_multiplier": "4",
        "atr_percentile_filter_max": "0.5",
        "take_profit_mode": "dynamic",
        "dynamic_two_r_break_even": True,
        "ema55_slope_lock_profit_trigger_r": 5,
        "dynamic_fee_offset_enabled": True,
        "ema55_slope_exit_enabled": True,
        "time_stop_break_even_enabled": False,
        "time_stop_break_even_bars": 10,
        "trend_ema_slope_filter_min_ratio": "-0.0005",
        "daily_filter_enabled": False,
        "daily_filter_boundary": "bjt_08",
        "daily_filter_mode": "disabled",
        "daily_filter_scope": "short_only",
        "daily_filter_ma_type": "ema",
        "daily_filter_period": 21,
        "risk_amount": "10",
    },
    "DOGE-USDT-SWAP": {
        "bar": "1H",
        "ema_type": "ma",
        "ema_period": 21,
        "trend_ema_type": "ma",
        "trend_ema_period": 21,
        "atr_period": 13,
        "atr_stop_multiplier": "2",
        "atr_take_multiplier": "4",
        "atr_percentile_filter_max": "0.5",
        "take_profit_mode": "dynamic",
        "dynamic_two_r_break_even": True,
        "dynamic_break_even_trigger_r": 2,
        "dynamic_protection_rules": (
            {
                "trigger_r": 2,
                "action": "break_even",
                "lock_r": None,
                "trail_mode": "none",
                "trail_every_r": None,
                "trail_add_r": None,
            },
            {
                "trigger_r": 6,
                "action": "lock_profit",
                "lock_r": 5,
                "trail_mode": "step",
                "trail_every_r": 1,
                "trail_add_r": 1,
            },
        ),
        "ema55_slope_lock_profit_trigger_r": 6,
        "dynamic_fee_offset_enabled": True,
        "dynamic_first_lock_r": 5,
        "dynamic_trailing_step_r": 1,
        "ema55_slope_exit_enabled": True,
        "time_stop_break_even_enabled": False,
        "time_stop_break_even_bars": 10,
        "trend_ema_slope_filter_min_ratio": "-0.0005",
        "daily_filter_enabled": False,
        "daily_filter_boundary": "bjt_08",
        "daily_filter_mode": "disabled",
        "daily_filter_scope": "short_only",
        "daily_filter_ma_type": "ma",
        "daily_filter_period": 20,
        "risk_amount": "10",
    },
}

_BTC_EMA55_SLOPE_SHORT_SYMBOL_DEFAULTS: dict[str, dict[str, object]] = {
    "BTC-USDT-SWAP": {
        "bar": "1H",
        "ema_type": "ema",
        "ema_period": 55,
        "trend_ema_type": "ema",
        "trend_ema_period": 55,
        "atr_period": 14,
        "atr_stop_multiplier": "2",
        "ema55_slope_exit_enabled": True,
        "ema55_slope_lock_profit_enabled": True,
        "ema55_slope_lock_profit_trigger_r": 5,
        "ema55_slope_negative_entry_bars": 1,
        "trend_ema_slope_filter_min_ratio": "-0.0005",
        "risk_amount": "10",
    },
}

_BODY_RETEST_SHORT_SYMBOL_DEFAULTS: dict[str, dict[str, object]] = {
    "BNB-USDT-SWAP": {
        "bar": "1H",
        "ema_type": "ma",
        "ema_period": 20,
        "trend_ema_type": "ma",
        "trend_ema_period": 20,
        "atr_period": 14,
        "atr_stop_multiplier": "2",
        "atr_take_multiplier": "4",
        "atr_percentile_filter_max": "0.5",
        "take_profit_mode": "dynamic",
        "dynamic_two_r_break_even": True,
        "dynamic_fee_offset_enabled": True,
        "ema55_slope_exit_enabled": True,
        "ema55_slope_lock_profit_trigger_r": 5,
        "time_stop_break_even_enabled": False,
        "time_stop_break_even_bars": 10,
        "trend_ema_slope_filter_min_ratio": "-0.0005",
        "body_retest_breakdown_atr_multiplier": "0.2",
        "body_retest_retest_atr_multiplier": "0.3",
        "body_retest_stop_buffer_atr_multiplier": "0.3",
        "body_retest_body_atr_limit": "1.0",
        "body_retest_watch_bars": 6,
        "daily_filter_enabled": False,
        "daily_filter_boundary": "bjt_08",
        "daily_filter_mode": "disabled",
        "daily_filter_scope": "short_only",
        "risk_amount": "10",
    },
}


def _xiaoyu_dynamic_rules() -> tuple[dict[str, object], ...]:
    return (
        {
            "trigger_r": 2,
            "action": "break_even",
            "lock_r": None,
            "trail_mode": "none",
            "trail_every_r": None,
            "trail_add_r": None,
        },
        {
            "trigger_r": 5,
            "action": "lock_profit",
            "lock_r": 4,
            "trail_mode": "step",
            "trail_every_r": 1,
            "trail_add_r": 1,
        },
    )


def _xiaoyu_symbol_defaults(
    *,
    bar: str,
    atr_period: int,
    atr_stop_multiplier: str,
    risk_amount: str,
) -> dict[str, object]:
    return {
        "bar": bar,
        "ema_type": "ema",
        "ema_period": 20,
        "trend_ema_type": "ema",
        "trend_ema_period": 25,
        "big_ema_period": 30,
        "atr_period": atr_period,
        "atr_stop_multiplier": atr_stop_multiplier,
        "atr_take_multiplier": "0",
        "take_profit_mode": "dynamic",
        "dynamic_two_r_break_even": True,
        "dynamic_break_even_trigger_r": 2,
        "dynamic_fee_offset_enabled": True,
        "dynamic_protection_rules": _xiaoyu_dynamic_rules(),
        "ema55_slope_exit_enabled": False,
        "trend_ema_close_exit_after_trigger_r_enabled": False,
        "time_stop_break_even_enabled": False,
        "time_stop_break_even_bars": 0,
        "trend_ema_slope_filter_enabled": False,
        "max_entries_per_trend": 1,
        "reentry_confirmation_enabled": False,
        "order_size": "0",
        "risk_amount": risk_amount,
    }


_XIAOYU_TRIPLE_SYMBOL_DEFAULTS: dict[str, dict[str, dict[str, object]]] = {
    "BTC-USDT-SWAP": {
        STRATEGY_TRIPLE_EMA_LONG_ID: _xiaoyu_symbol_defaults(
            bar="4H", atr_period=10, atr_stop_multiplier="3", risk_amount="3"
        ),
        STRATEGY_TRIPLE_EMA_SHORT_ID: _xiaoyu_symbol_defaults(
            bar="4H", atr_period=10, atr_stop_multiplier="1", risk_amount="3"
        ),
    },
    "ETH-USDT-SWAP": {
        STRATEGY_TRIPLE_EMA_LONG_ID: _xiaoyu_symbol_defaults(
            bar="4H", atr_period=10, atr_stop_multiplier="1.5", risk_amount="0"
        ),
        STRATEGY_TRIPLE_EMA_SHORT_ID: _xiaoyu_symbol_defaults(
            bar="4H", atr_period=10, atr_stop_multiplier="1", risk_amount="0"
        ),
    },
    "SOL-USDT-SWAP": {
        STRATEGY_TRIPLE_EMA_LONG_ID: _xiaoyu_symbol_defaults(
            bar="1H", atr_period=10, atr_stop_multiplier="3", risk_amount="10"
        ),
        STRATEGY_TRIPLE_EMA_SHORT_ID: _xiaoyu_symbol_defaults(
            bar="1H", atr_period=10, atr_stop_multiplier="1", risk_amount="10"
        ),
    },
    "DOGE-USDT-SWAP": {
        STRATEGY_TRIPLE_EMA_LONG_ID: _xiaoyu_symbol_defaults(
            bar="4H", atr_period=10, atr_stop_multiplier="3", risk_amount="5"
        ),
        STRATEGY_TRIPLE_EMA_SHORT_ID: _xiaoyu_symbol_defaults(
            bar="4H", atr_period=14, atr_stop_multiplier="2", risk_amount="5"
        ),
    },
}


def get_strategy_symbol_parameter_defaults(
    strategy_id: str,
    symbol: str,
    scope: PageScope,
) -> dict[str, object]:
    normalized_symbol = str(symbol or "").strip().upper()
    if strategy_id == STRATEGY_XZZB_WEEKLY_B_ID:
        from okx_quant.strategies.xzzb_weekly import BEST_PRESETS
        preset = BEST_PRESETS.get(normalized_symbol.split("-")[0])
        if preset is None:
            return {}
        bar, period = preset
        return {
            "bar": bar,
            "atr_period": period,
            "mtf_filter_bar": "1D" if bar in ("1H", "4H") else "1W",
            "risk_amount": "100",
            "signal_mode": "both",
        }
    if strategy_id == "sar_ef":
        from okx_quant.strategies.sar_ef import PRESETS

        base = normalized_symbol.split("-")[0]
        preset = PRESETS.get(base)
        if preset is None or normalized_symbol not in {base, f"{base}-USDT-SWAP"}:
            return {}
        defaults: dict[str, object] = {
            "bar": preset.bar,
            "sar_version": preset.version,
            "atr_period": preset.period,
            "risk_amount": str(preset.risk),
            "signal_mode": "both",
        }
        if preset.higher:
            defaults["mtf_filter_bar"] = preset.higher
        return defaults
    if strategy_id == STRATEGY_DYNAMIC_LONG_ID:
        defaults = _DYNAMIC_LONG_4COIN_DEFAULTS.get(normalized_symbol)
    elif strategy_id == STRATEGY_BTC_EMA55_SLOPE_SHORT_ID:
        defaults = _BTC_EMA55_SLOPE_SHORT_SYMBOL_DEFAULTS.get(normalized_symbol)
    elif strategy_id == STRATEGY_EMA55_SLOPE_SHORT_ID:
        defaults = _SLOPE_SHORT_SYMBOL_DEFAULTS.get(normalized_symbol)
    elif strategy_id == STRATEGY_BODY_RETEST_SHORT_ID:
        defaults = _BODY_RETEST_SHORT_SYMBOL_DEFAULTS.get(normalized_symbol)
    elif strategy_id in {STRATEGY_TRIPLE_EMA_LONG_ID, STRATEGY_TRIPLE_EMA_SHORT_ID}:
        defaults = _XIAOYU_TRIPLE_SYMBOL_DEFAULTS.get(normalized_symbol, {}).get(strategy_id)
    else:
        defaults = None
    if not defaults:
        return {}
    scoped = dict(defaults)
    if strategy_id in {STRATEGY_BTC_EMA55_SLOPE_SHORT_ID, STRATEGY_EMA55_SLOPE_SHORT_ID}:
        scoped.setdefault("ema55_slope_same_bar_reentry_block", True)
        scoped.setdefault("ema55_slope_dynamic_exit_requires_bear_reentry", False)
        scoped.setdefault("ema55_slope_dynamic_exit_bear_reentry_break_prev_low", False)
    if scope == "backtest":
        scoped.pop("startup_chase_window_seconds", None)
        if "risk_amount" in scoped:
            scoped["risk_amount"] = "100"
    return scoped
