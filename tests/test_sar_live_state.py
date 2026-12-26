import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from okx_quant.sar_live_state import exclusive_session, read_state, state_path, write_state


class SarLiveStateTest(unittest.TestCase):
    def test_state_round_trip_including_pending_order(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "state.json"
            self.assertEqual(read_state(path), {})
            state = {"pending": {"id": "order1", "role": "exit"}, "position": {"size": "2"}}
            write_state(path, state)
            self.assertEqual(read_state(path), state)
            state.pop("pending")
            write_state(path, state)
            self.assertEqual(read_state(path), state)

    def test_state_replace_retries_temporary_windows_permission_error(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "state.json"
            real_replace = os.replace
            calls = 0

            def replace_with_one_transient_failure(source, target):
                nonlocal calls
                calls += 1
                if calls == 1:
                    raise PermissionError("temporary Windows file lock")
                real_replace(source, target)

            with patch("okx_quant.sar_live_state.os.replace", side_effect=replace_with_one_transient_failure):
                write_state(path, {"running": True})

            self.assertEqual(read_state(path), {"running": True})
            self.assertEqual(calls, 2)
            self.assertEqual(list(Path(directory).glob("*.tmp")), [])

    def test_account_environment_and_instrument_separation(self):
        credentials = SimpleNamespace(api_key="test")
        config = SimpleNamespace(environment="demo", inst_id="XAU-USDT-SWAP",
                                 trade_mode="cross", position_mode="net")
        original = state_path(credentials, config)
        config.environment = "live"
        self.assertNotEqual(original, state_path(credentials, config))
        config.environment = "demo"
        config.inst_id = "NVDA-USDT-SWAP"
        self.assertNotEqual(original, state_path(credentials, config))
        self.assertNotEqual(original, state_path(SimpleNamespace(api_key="other"), config))

    def test_exclusive_lock_rejects_second_session(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "state.json"
            with exclusive_session(path):
                with self.assertRaisesRegex(RuntimeError, "已有 SAR 策略运行"):
                    with exclusive_session(path):
                        self.fail("second session must not acquire the lock")
