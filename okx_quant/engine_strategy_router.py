from __future__ import annotations

from typing import TYPE_CHECKING

from okx_quant.models import Credentials, StrategyConfig
from okx_quant.okx_client import OkxApiError
from okx_quant.strategy_runtime_registry import get_strategy_runtime_profile

if TYPE_CHECKING:
    from okx_quant.engine import StrategyEngine


class EngineStrategyRouter:
    def __init__(self, engine: StrategyEngine) -> None:
        self._engine = engine

    def run(self, credentials: Credentials, config: StrategyConfig) -> None:
        from okx_quant import engine as engine_module

        engine = self._engine
        try:
            profile = get_strategy_runtime_profile(config.strategy_id)
            signal_instrument = engine._get_instrument_with_retry(config.inst_id)
            if signal_instrument.state.lower() != "live":
                raise RuntimeError(f"{signal_instrument.inst_id} 当前不可交易，状态：{signal_instrument.state}")

            if config.run_mode == "signal_only":
                getattr(engine, profile.signal_only_handler)(config, signal_instrument)
                return

            trade_inst_id = engine_module.resolve_trade_inst_id(config)
            trade_instrument = engine._get_instrument_with_retry(trade_inst_id)
            if trade_instrument.state.lower() != "live":
                raise RuntimeError(f"{trade_instrument.inst_id} 当前不可交易，状态：{trade_instrument.state}")
            if trade_instrument.inst_type == "SPOT":
                raise RuntimeError("当前版本只支持永续或期权下单，现货暂时仅支持作为触发价格来源")

            if config.run_mode != "signal_only" and profile.family in {"sar_ef", "xzzb_weekly"}:
                try:
                    account_available = engine._retry_policy.has_account_instrument(
                        credentials,
                        config,
                        inst_type=trade_instrument.inst_type,
                        inst_id=trade_instrument.inst_id,
                    )
                except Exception as exc:
                    if isinstance(exc, OkxApiError) and str(exc.code or "").strip() == "51001":
                        raise RuntimeError(
                            f"合约在当前环境不可用，已停止自动启动，请核对合约配置 "
                            f"| 标的={trade_instrument.inst_id} | 环境={config.environment} "
                            f"| code={exc.code} | {str(exc).strip()}"
                        ) from exc
                    raise RuntimeError(
                        f"核验账户可用合约失败 | 标的={trade_instrument.inst_id} "
                        f"| 环境={config.environment} | {str(exc).strip() or type(exc).__name__}"
                    ) from exc
                if not account_available:
                    raise RuntimeError(
                        f"合约在当前环境不可用，已停止自动启动，请核对合约配置 "
                        f"| 标的={trade_instrument.inst_id} | 环境={config.environment}"
                    )

            if (config.environment == "demo" and config.run_mode == "trade"
                    and profile.family in {"sar_ef", "xzzb_weekly"} and trade_instrument.inst_type == "SWAP"):
                trade_instrument = engine._retry_policy.call_okx_read_with_retry(
                    f"读取模拟盘合约规格 {trade_inst_id}",
                    lambda: engine._client.demo_swap_spec(credentials, trade_instrument),
                )
            engine_module.validate_entry_side_mode_support(config)
            if profile.supports_exchange_trade and engine_module.can_use_exchange_managed_orders(
                config,
                signal_instrument,
                trade_instrument,
            ):
                exchange_instrument = signal_instrument
                if profile.exchange_trade_instrument_role == "trade":
                    exchange_instrument = trade_instrument
                getattr(engine, profile.exchange_trade_handler)(credentials, config, exchange_instrument)
            else:
                getattr(engine, profile.local_trade_handler)(
                    credentials,
                    config,
                    signal_instrument,
                    trade_instrument,
                )
        except Exception as exc:
            engine.last_run_error = str(exc).strip() or type(exc).__name__
            engine._notify_error(config, str(exc))
            engine._logger(f"策略停止，原因：{exc}")
        finally:
            engine._stop_event.set()
