from __future__ import annotations

from decimal import Decimal
from threading import Event
from unittest import TestCase

from okx_quant.engine_strategy_router import EngineStrategyRouter
from okx_quant.models import Credentials, Instrument, StrategyConfig
from okx_quant.okx_client import OkxApiError, OkxRestClient
from okx_quant.strategy_catalog import STRATEGY_XZZB_WEEKLY_B_ID


class _RetryPolicy:
    def call_okx_read_with_retry(self, label, fn):
        return fn()

    def __init__(self, available: bool | Exception) -> None:
        self.available = available
        self.calls: list[tuple[str, str, str]] = []

    def has_account_instrument(self, _credentials, config, *, inst_type: str, inst_id: str) -> bool:  # noqa: ANN001
        self.calls.append((config.environment, inst_type, inst_id))
        if isinstance(self.available, Exception):
            raise self.available
        return self.available


class _Engine:
    def __init__(self, available: bool | Exception) -> None:
        self._stop_event = Event()
        self._retry_policy = _RetryPolicy(available)
        self._client = self
        self.logs: list[str] = []
        self.errors: list[str] = []
        self.trade_started = False
        self.last_run_error = ""

    def demo_swap_spec(self, credentials, instrument):
        return instrument

    @staticmethod
    def _get_instrument_with_retry(inst_id: str) -> Instrument:
        return Instrument(
            inst_id=inst_id,
            inst_type="SWAP",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("1"),
            min_size=Decimal("1"),
            state="live",
            settle_ccy="USDT",
        )

    def _run_sar_ef_local_strategy(self, *_args) -> None:  # noqa: ANN002
        self.trade_started = True

    def _run_xzzb_weekly_local_strategy(self, *_args) -> None:  # noqa: ANN002
        self.trade_started = True

    def _notify_error(self, _config, message: str) -> None:  # noqa: ANN001
        self.errors.append(message)

    def _logger(self, message: str) -> None:
        self.logs.append(message)


def _config() -> StrategyConfig:
    return StrategyConfig(
        inst_id="SOXL-USDT-SWAP",
        bar="1H",
        ema_period=50,
        atr_period=20,
        atr_stop_multiplier=Decimal("2"),
        atr_take_multiplier=Decimal("4"),
        order_size=Decimal("1"),
        trade_mode="cross",
        signal_mode="both",
        position_mode="long_short",
        environment="demo",
        tp_sl_trigger_type="last",
        strategy_id="sar_ef",
        run_mode="trade",
    )


class EngineStrategyRouterAccountInstrumentTest(TestCase):
    credentials = Credentials(api_key="k", secret_key="s", passphrase="p")

    def test_unavailable_account_instrument_blocks_sar_and_names_environment(self) -> None:
        engine = _Engine(False)

        EngineStrategyRouter(engine).run(self.credentials, _config())  # type: ignore[arg-type]

        self.assertFalse(engine.trade_started)
        self.assertEqual(engine._retry_policy.calls, [("demo", "SWAP", "SOXL-USDT-SWAP")])
        self.assertIn("标的=SOXL-USDT-SWAP | 环境=demo", engine.last_run_error)
        self.assertIn("合约在当前环境不可用", engine.last_run_error)
        self.assertIn("请核对", engine.last_run_error)

    def test_available_account_instrument_allows_sar(self) -> None:
        engine = _Engine(True)

        EngineStrategyRouter(engine).run(self.credentials, _config())  # type: ignore[arg-type]

        self.assertTrue(engine.trade_started)
        self.assertEqual(engine._retry_policy.calls, [("demo", "SWAP", "SOXL-USDT-SWAP")])
        self.assertFalse(engine.errors)

    def test_preflight_read_failure_keeps_context_and_blocks_sar(self) -> None:
        engine = _Engine(RuntimeError("HTTP 403"))

        EngineStrategyRouter(engine).run(self.credentials, _config())  # type: ignore[arg-type]

        self.assertFalse(engine.trade_started)
        self.assertIn("标的=SOXL-USDT-SWAP | 环境=demo", engine.last_run_error)
        self.assertIn("HTTP 403", engine.last_run_error)

    def test_nonexistent_account_instrument_code_is_manual_check_block(self) -> None:
        engine = _Engine(OkxApiError("Instrument ID 不存在", code="51001"))

        EngineStrategyRouter(engine).run(self.credentials, _config())  # type: ignore[arg-type]

        self.assertFalse(engine.trade_started)
        self.assertIn("合约在当前环境不可用", engine.last_run_error)
        self.assertIn("code=51001", engine.last_run_error)
        self.assertIn("标的=SOXL-USDT-SWAP | 环境=demo", engine.last_run_error)

    def test_signal_only_does_not_run_account_instrument_preflight(self) -> None:
        engine = _Engine(False)
        config = _config()
        config = config.__class__(**{**config.__dict__, "run_mode": "signal_only"})

        EngineStrategyRouter(engine).run(self.credentials, config)  # type: ignore[arg-type]

        self.assertEqual(engine._retry_policy.calls, [])

    def test_client_preflight_uses_authenticated_environment_and_requires_live_state(self) -> None:
        requests: list[tuple[str, dict[str, str], bool]] = []

        class _Client:
            @staticmethod
            def _request(method, path, *, params, auth, credentials, simulated):  # noqa: ANN001,ANN003,ARG004
                requests.append((path, params, simulated))
                return {"data": [{"instId": "SOXL-USDT-SWAP"}]}

        available = OkxRestClient.has_account_instrument(
            _Client(),  # type: ignore[arg-type]
            self.credentials,
            environment="demo",
            inst_type="SWAP",
            inst_id="SOXL-USDT-SWAP",
        )

        self.assertFalse(available)
        self.assertEqual(
            requests,
            [("/api/v5/account/instruments", {"instType": "SWAP", "instId": "SOXL-USDT-SWAP"}, True)],
        )

    def test_unavailable_account_instrument_blocks_xzzb_b_too(self) -> None:
        engine = _Engine(False)
        config = _config()
        config = config.__class__(**{**config.__dict__, "strategy_id": STRATEGY_XZZB_WEEKLY_B_ID})

        EngineStrategyRouter(engine).run(self.credentials, config)  # type: ignore[arg-type]

        self.assertFalse(engine.trade_started)
        self.assertIn("合约在当前环境不可用", engine.last_run_error)
        self.assertEqual(engine._retry_policy.calls, [("demo", "SWAP", "SOXL-USDT-SWAP")])

    def test_available_account_instrument_allows_xzzb_b(self) -> None:
        engine = _Engine(True)
        config = _config()
        config = config.__class__(**{**config.__dict__, "strategy_id": STRATEGY_XZZB_WEEKLY_B_ID})

        EngineStrategyRouter(engine).run(self.credentials, config)  # type: ignore[arg-type]

        self.assertTrue(engine.trade_started)
        self.assertEqual(engine._retry_policy.calls, [("demo", "SWAP", "SOXL-USDT-SWAP")])
        self.assertFalse(engine.errors)
