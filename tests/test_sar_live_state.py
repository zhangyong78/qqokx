import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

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
