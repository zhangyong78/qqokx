import http.client
import json
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import MagicMock, patch

from okx_quant.client_order_id import CUSTOM_ORDER_ID_PREFIX, OKX_BROKER_TAG
from okx_quant.models import Credentials, Instrument, OrderPlan, StrategyConfig
from okx_quant.okx_client import OkxApiError, OkxOrderStatus, OkxRestClient, OkxTicker, _okx_trade_order_request_log_fragment


class OkxClientOrderRequestTest(TestCase):
    def test_get_option_summaries_uses_inst_family(self) -> None:
        client = OkxRestClient()
        client._request = MagicMock(return_value={"data": [{"instId": "BTC-USD-261225-80000-C"}]})

        summaries = client.get_option_summaries("btc-usd")

        self.assertEqual(summaries[0]["instId"], "BTC-USD-261225-80000-C")
        client._request.assert_called_once_with(
            "GET", "/api/v5/public/opt-summary", params={"instFamily": "BTC-USD"}
        )

    def test_get_option_summaries_rejects_invalid_family(self) -> None:
        client = OkxRestClient()
        client._request = MagicMock()

        with self.assertRaises(ValueError):
            client.get_option_summaries("")

        client._request.assert_not_called()

    def test_detach_profile_websockets_removes_connections_before_they_stop(self) -> None:
        client = OkxRestClient()
        credentials = Credentials(api_key="key", secret_key="secret", passphrase="pass", profile_name="159")
        key = (credentials.api_key, credentials.profile_name, "live")
        private_connection = MagicMock()
        algo_connection = MagicMock()
        client._private_ws_connections[key] = private_connection
        client._algo_ws_connections[key] = algo_connection

        detached = client.detach_profile_websockets(credentials, environment="live")

        self.assertEqual(detached, (private_connection, algo_connection))
        self.assertNotIn(key, client._private_ws_connections)
        self.assertNotIn(key, client._algo_ws_connections)
        private_connection.stop.assert_not_called()
        algo_connection.stop.assert_not_called()

    def test_get_option_tick_bands_parses_live_price_ranges(self) -> None:
        client = OkxRestClient()
        client._request = MagicMock(
            return_value={
                "data": [
                    {
                        "instFamily": "BTC-USD",
                        "instType": "OPTION",
                        "tickBand": [
                            {"minPx": "0", "maxPx": "0.005", "tickSz": "0.0001"},
                            {"minPx": "0.005", "maxPx": "10000000", "tickSz": "0.0005"},
                        ],
                    }
                ]
            }
        )

        bands = client.get_option_tick_bands("BTC-USD")

        self.assertEqual([(band.min_price, band.max_price, band.tick_size) for band in bands], [
            (Decimal("0"), Decimal("0.005"), Decimal("0.0001")),
            (Decimal("0.005"), Decimal("10000000"), Decimal("0.0005")),
        ])

    def test_get_option_tick_bands_reuses_recent_cache(self) -> None:
        client = OkxRestClient()
        client._request = MagicMock(
            return_value={
                "data": [
                    {
                        "tickBand": [
                            {"minPx": "0", "maxPx": "0.005", "tickSz": "0.0001"},
                            {"minPx": "0.005", "maxPx": "10000000", "tickSz": "0.0005"},
                        ]
                    }
                ]
            }
        )

        first = client.get_option_tick_bands("ETH-USD")
        second = client.get_option_tick_bands("ETH-USD")

        self.assertEqual(first, second)
        client._request.assert_called_once()

    def test_place_simple_order_reuses_supplied_instrument(self) -> None:
        client = OkxRestClient()
        client.get_instrument = MagicMock(side_effect=AssertionError("supplied instrument must be reused"))  # type: ignore[method-assign]
        client._request = MagicMock(
            return_value={"data": [{"ordId": "ord-1", "clOrdId": "client-1", "sCode": "0", "sMsg": ""}]}
        )
        instrument = Instrument(
            inst_id="BTC-USD-260830-76500-P",
            inst_type="OPTION",
            tick_size=Decimal("0.0001"),
            lot_size=Decimal("1"),
            min_size=Decimal("1"),
            state="live",
            ct_val=Decimal("1"),
            ct_mult=Decimal("0.01"),
            ct_val_ccy="BTC",
        )

        result = client.place_simple_order(
            Credentials(api_key="key", secret_key="secret", passphrase="pass", profile_name="159"),
            self._strategy_config(instrument.inst_id),
            inst_id=instrument.inst_id,
            side="sell",
            size=Decimal("1"),
            ord_type="limit",
            price=Decimal("0.0018"),
            instrument=instrument,
        )

        self.assertEqual(result.ord_id, "ord-1")
        client.get_instrument.assert_not_called()

    def test_book_ticket_keeps_confirmed_hedge_close_side(self) -> None:
        client = OkxRestClient()
        client._request = MagicMock(return_value={"data": [{"ordId": "ord-1", "sCode": "0"}]})
        client._enforce_order_size_safety_limit = MagicMock()
        client._derivative_order_pos_side = MagicMock(return_value="long")
        client._reduce_only_order_pos_side = MagicMock(return_value="long")
        inst = Instrument(inst_id="BTC-USDT-SWAP", inst_type="SWAP", tick_size=Decimal("0.1"),
                          lot_size=Decimal("0.01"), min_size=Decimal("0.01"), state="live")
        creds = Credentials(api_key="key", secret_key="secret", passphrase="pass")
        client.place_simple_order(creds, self._strategy_config(inst.inst_id),
                                  inst_id=inst.inst_id, side="buy", size=Decimal("0.5"),
                                  ord_type="limit", price=Decimal("59000"), pos_side="short",
                                  instrument=inst, book_ticket=True)
        body = client._request.call_args.kwargs["body"]
        self.assertEqual(body["posSide"], "short")
        self.assertNotIn("reduceOnly", body)
        self.assertEqual(body["side"], "buy")

    def test_book_spot_market_uses_cash_and_coin_size_for_both_sides(self) -> None:
        client = OkxRestClient()
        client._request = MagicMock(return_value={"data": [{"ordId": "ord-1", "sCode": "0"}]})
        client._enforce_order_size_safety_limit = MagicMock()
        client._spot_td_mode_for_account = MagicMock(return_value="cross")
        inst = Instrument(inst_id="BTC-USDT", inst_type="SPOT", tick_size=Decimal("0.1"),
                          lot_size=Decimal("0.01"), min_size=Decimal("0.01"), state="live")
        creds = Credentials(api_key="key", secret_key="secret", passphrase="pass")
        for side in ("buy", "sell"):
            with self.subTest(side=side):
                client.place_simple_order(creds, self._strategy_config(inst.inst_id),
                                          inst_id=inst.inst_id, side=side, size=Decimal("0.5"),
                                          ord_type="market", instrument=inst, book_ticket=True)
                body = client._request.call_args.kwargs["body"]
                self.assertEqual((body["tdMode"], body["tgtCcy"], body["banAmend"]), ("cash", "base_ccy", True))
                self.assertNotIn("px", body)

    @staticmethod
    def _strategy_config(inst_id: str) -> StrategyConfig:
        return StrategyConfig(
            inst_id=inst_id,
            trade_inst_id=inst_id,
            local_tp_sl_inst_id=inst_id,
            bar="1H",
            ema_period=21,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="last",
            tp_sl_mode="exchange",
            take_profit_mode="dynamic",
            risk_amount=Decimal("10"),
        )

    @staticmethod
    def _ticker(inst_id: str, price: str) -> OkxTicker:
        value = Decimal(price)
        return OkxTicker(inst_id=inst_id, last=value, bid=value, ask=value, mark=value, index=value, raw={})

    def test_place_simple_order_blocks_btc_exposure_above_one_before_request(self) -> None:
        client = OkxRestClient()

        def _stub_request(method: str, path: str, params=None, body=None, **kwargs):
            if path == "/api/v5/public/instruments":
                return {
                    "data": [
                        {
                            "instId": "BTC-USDT-SWAP",
                            "instType": "SWAP",
                            "tickSz": "0.1",
                            "lotSz": "1",
                            "minSz": "1",
                            "state": "live",
                            "settleCcy": "USDT",
                            "ctVal": "0.01",
                            "ctMult": "1",
                            "ctValCcy": "BTC",
                            "uly": "BTC-USDT",
                            "instFamily": "BTC-USDT",
                        }
                    ]
                }
            if path == "/api/v5/account/config":
                return {"data": [{"posMode": "net_mode"}]}
            self.fail(f"should block before sending order request: {method} {path}")

        client._request = _stub_request  # type: ignore[method-assign]

        with self.assertRaises(OkxApiError) as ctx:
            client.place_simple_order(
                Credentials(api_key="", secret_key="", passphrase=""),
                self._strategy_config("BTC-USDT-SWAP"),
                inst_id="BTC-USDT-SWAP",
                side="buy",
                size=Decimal("101"),
                ord_type="market",
            )

        self.assertIn("BTC", str(ctx.exception))
        self.assertIn("1", str(ctx.exception))

    def test_place_simple_order_blocks_non_btc_notional_above_5000_before_request(self) -> None:
        client = OkxRestClient()
        client.get_ticker = lambda inst_id: self._ticker(inst_id, "2300")  # type: ignore[method-assign]

        def _stub_request(method: str, path: str, params=None, body=None, **kwargs):
            if path == "/api/v5/public/instruments":
                return {
                    "data": [
                        {
                            "instId": "ETH-USDT-SWAP",
                            "instType": "SWAP",
                            "tickSz": "0.01",
                            "lotSz": "1",
                            "minSz": "1",
                            "state": "live",
                            "settleCcy": "USDT",
                            "ctVal": "0.1",
                            "ctMult": "1",
                            "ctValCcy": "ETH",
                            "uly": "ETH-USDT",
                            "instFamily": "ETH-USDT",
                        }
                    ]
                }
            if path == "/api/v5/account/config":
                return {"data": [{"posMode": "net_mode"}]}
            self.fail(f"should block before sending order request: {method} {path}")

        client._request = _stub_request  # type: ignore[method-assign]

        with self.assertRaises(OkxApiError) as ctx:
            client.place_simple_order(
                Credentials(api_key="", secret_key="", passphrase=""),
                self._strategy_config("ETH-USDT-SWAP"),
                inst_id="ETH-USDT-SWAP",
                side="buy",
                size=Decimal("22"),
                ord_type="market",
            )

        self.assertIn("5000", str(ctx.exception))

    def test_get_instrument_prefers_local_metadata_cache_when_requested(self) -> None:
        client = OkxRestClient()
        payload = {
            "version": 1,
            "items": [
                {
                    "inst_id": "BTC-USDT-SWAP",
                    "inst_type": "SWAP",
                    "tick_size": "0.1",
                    "lot_size": "0.01",
                    "min_size": "0.01",
                    "state": "live",
                    "settle_ccy": "USDT",
                    "ct_val": None,
                    "ct_mult": None,
                    "ct_val_ccy": None,
                    "uly": "BTC-USDT",
                    "inst_family": "BTC-USDT",
                }
            ],
        }

        with TemporaryDirectory() as temp_dir:
            cache_path = Path(temp_dir) / "instrument_metadata_cache.json"
            cache_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            with patch("okx_quant.okx_client.instrument_metadata_cache_file_path", return_value=cache_path):
                client._request = lambda *args, **kwargs: self.fail("should not call remote instruments")  # type: ignore[method-assign]
                instrument = client.get_instrument("BTC-USDT-SWAP", prefer_cached=True)

        self.assertEqual(instrument.inst_id, "BTC-USDT-SWAP")
        self.assertEqual(instrument.tick_size, Decimal("0.1"))
        self.assertEqual(instrument.min_size, Decimal("0.01"))

    def test_get_instruments_fall_back_to_local_metadata_cache_on_network_error(self) -> None:
        client = OkxRestClient()
        payload = {
            "version": 1,
            "items": [
                {
                    "inst_id": "ETH-USDT-SWAP",
                    "inst_type": "SWAP",
                    "tick_size": "0.01",
                    "lot_size": "0.1",
                    "min_size": "0.1",
                    "state": "live",
                    "settle_ccy": "USDT",
                    "ct_val": None,
                    "ct_mult": None,
                    "ct_val_ccy": None,
                    "uly": "ETH-USDT",
                    "inst_family": "ETH-USDT",
                }
            ],
        }

        with TemporaryDirectory() as temp_dir:
            cache_path = Path(temp_dir) / "instrument_metadata_cache.json"
            cache_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            with patch("okx_quant.okx_client.instrument_metadata_cache_file_path", return_value=cache_path):
                client._request = lambda *args, **kwargs: (_ for _ in ()).throw(OkxApiError("网络错误：timeout"))  # type: ignore[method-assign]
                instruments = client.get_instruments("SWAP")

        self.assertEqual([item.inst_id for item in instruments], ["ETH-USDT-SWAP"])

    def test_get_positions_prefers_ws_snapshot_when_available(self) -> None:
        client = OkxRestClient()
        client.get_cached_private_positions = lambda credentials, environment: (  # type: ignore[method-assign]
            3,
            [
                type("P", (), {"inst_type": "SWAP", "inst_id": "BTC-USDT-SWAP", "pos_side": "net"})(),
                type("P", (), {"inst_type": "OPTION", "inst_id": "BTC-USD-260626-80000-C", "pos_side": "long"})(),
            ],
        )
        client._request = lambda *args, **kwargs: self.fail("should not call REST positions")  # type: ignore[method-assign]

        positions = client.get_positions(
            Credentials(api_key="k", secret_key="s", passphrase="p"),
            environment="live",
            inst_type="OPTION",
        )

        self.assertEqual(len(positions), 1)
        self.assertEqual(positions[0].inst_id, "BTC-USD-260626-80000-C")

    def test_get_account_overview_prefers_ws_snapshot_when_available(self) -> None:
        client = OkxRestClient()
        overview = object()
        client.get_cached_private_account_overview = lambda credentials, environment: (1, overview)  # type: ignore[method-assign]
        client._request = lambda *args, **kwargs: self.fail("should not call REST account overview")  # type: ignore[method-assign]

        result = client.get_account_overview(
            Credentials(api_key="k", secret_key="s", passphrase="p"),
            environment="demo",
        )

        self.assertIs(result, overview)

    def test_wait_private_order_update_uses_ws_snapshot_when_available(self) -> None:
        client = OkxRestClient()

        class _StubWs:
            def wait_for_order_update(self, **kwargs):  # noqa: ANN003
                self.kwargs = kwargs
                return (
                    7,
                    {
                        "ordId": "123",
                        "instId": "BTC-USDT-SWAP",
                        "state": "filled",
                        "side": "sell",
                        "ordType": "limit",
                        "px": "70000",
                        "avgPx": "70001",
                        "sz": "2",
                        "accFillSz": "2",
                    },
                )

        stub = _StubWs()
        client._private_ws_connection_for = lambda *args, **kwargs: stub  # type: ignore[method-assign]

        result = client.wait_private_order_update(
            Credentials(api_key="k", secret_key="s", passphrase="p"),
            environment="demo",
            inst_id="BTC-USDT-SWAP",
            ord_id="123",
            timeout=0.1,
        )

        assert result is not None
        version, status = result
        self.assertEqual(version, 7)
        self.assertIsInstance(status, OkxOrderStatus)
        self.assertEqual(status.ord_id, "123")
        self.assertEqual(status.state, "filled")
        self.assertEqual(status.filled_size, Decimal("2"))
        self.assertEqual(stub.kwargs["ord_id"], "123")

    def test_wait_private_order_update_returns_none_when_ws_disabled(self) -> None:
        client = OkxRestClient()
        with patch.dict("os.environ", {"QQOKX_PRIVATE_WS_ENABLED": "0"}):
            result = client.wait_private_order_update(
                Credentials(api_key="k", secret_key="s", passphrase="p"),
                environment="live",
                inst_id="BTC-USDT-SWAP",
                ord_id="123",
                timeout=0.1,
            )
        self.assertIsNone(result)

    def test_get_private_ws_debug_status_reports_disabled_mode(self) -> None:
        client = OkxRestClient()

        with patch.dict("os.environ", {"QQOKX_PRIVATE_WS_ENABLED": "0"}):
            status = client.get_private_ws_debug_status(
                Credentials(api_key="k", secret_key="s", passphrase="p"),
                environment="live",
            )

        self.assertFalse(status["enabled"])
        self.assertEqual(status["reason"], "disabled")

    def test_get_private_ws_debug_status_uses_connection_snapshot(self) -> None:
        client = OkxRestClient()

        class _StubWs:
            @staticmethod
            def debug_status():
                return {
                    "connected": True,
                    "last_error": "",
                    "version": 9,
                    "positions_version": 7,
                    "positions_received_at": 1700000000.0,
                    "account_version": 8,
                    "account_received_at": 1700000001.0,
                    "environment": "demo",
                }

        client._private_ws_connection_for = lambda *args, **kwargs: _StubWs()  # type: ignore[method-assign]

        status = client.get_private_ws_debug_status(
            Credentials(api_key="k", secret_key="s", passphrase="p"),
            environment="demo",
        )

        self.assertTrue(status["enabled"])
        self.assertTrue(status["available"])
        self.assertTrue(status["connected"])
        self.assertEqual(status["positions_version"], 7)

    def test_get_cached_algo_order_statuses_parses_business_ws_payload(self) -> None:
        client = OkxRestClient()

        class _StubAlgoWs:
            @staticmethod
            def get_latest_orders(*, limit: int):
                assert limit == 20
                return 11, [
                    {
                        "algoId": "algo-1",
                        "instId": "BTC-USDT-SWAP",
                        "instType": "SWAP",
                        "state": "live",
                        "side": "sell",
                        "ordType": "conditional",
                        "triggerPx": "71000",
                        "orderPx": "-1",
                        "sz": "2",
                    }
                ]

        client._algo_ws_connection_for = lambda *args, **kwargs: _StubAlgoWs()  # type: ignore[method-assign]

        result = client.get_cached_algo_order_statuses(
            Credentials(api_key="k", secret_key="s", passphrase="p"),
            environment="demo",
            limit=20,
        )

        assert result is not None
        version, items = result
        self.assertEqual(version, 11)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0].source_kind, "algo")
        self.assertEqual(items[0].algo_id, "algo-1")
        self.assertEqual(items[0].trigger_price, Decimal("71000"))

    def test_add_private_update_listener_returns_connection_unsubscribe(self) -> None:
        client = OkxRestClient()
        unsubscribe = MagicMock()

        class _StubPrivateWs:
            @staticmethod
            def add_update_listener(listener):  # noqa: ANN001
                listener("orders", 3)
                return unsubscribe

        client._private_ws_connection_for = lambda *args, **kwargs: _StubPrivateWs()  # type: ignore[method-assign]
        received: list[tuple[str, int]] = []

        result = client.add_private_update_listener(
            Credentials(api_key="k", secret_key="s", passphrase="p"),
            environment="demo",
            listener=lambda channel, version: received.append((channel, version)),
        )

        self.assertIs(result, unsubscribe)
        self.assertEqual(received, [("orders", 3)])

    def test_get_cached_public_market_snapshots_use_ws_payloads(self) -> None:
        client = OkxRestClient()

        class _StubPublicWs:
            def get_latest_ticker(self, inst_id: str):
                return 5, {"instId": inst_id, "last": "70000", "bidPx": "69999", "askPx": "70001"}

            def get_latest_order_book(self, inst_id: str):
                return 6, {"bids": [["69999", "1.2"]], "asks": [["70001", "0.8"]]}

        client._public_ws_connection_for = lambda **kwargs: _StubPublicWs()  # type: ignore[method-assign]

        ticker_payload = client.get_cached_public_ticker("BTC-USDT-SWAP", environment="demo")
        book_payload = client.get_cached_public_order_book("BTC-USDT-SWAP", environment="demo")

        assert ticker_payload is not None
        assert book_payload is not None
        ticker_version, ticker = ticker_payload
        book_version, book = book_payload
        self.assertEqual(ticker_version, 5)
        self.assertEqual(book_version, 6)
        self.assertEqual(ticker.last, Decimal("70000"))
        self.assertEqual(book.bids[0][0], Decimal("69999"))
        self.assertEqual(book.asks[0][1], Decimal("0.8"))

    def test_get_trigger_price_prefers_cached_public_ticker_when_available(self) -> None:
        client = OkxRestClient()
        watched: list[tuple[str, str]] = []

        client.ensure_public_ws_market_watch = lambda inst_id, environment: watched.append((inst_id, environment))  # type: ignore[method-assign]
        client.get_cached_public_ticker = lambda inst_id, environment: (  # type: ignore[method-assign]
            5,
            type(
                "Ticker",
                (),
                {
                    "inst_id": inst_id,
                    "last": Decimal("70000"),
                    "bid": Decimal("69999"),
                    "ask": Decimal("70001"),
                    "mark": Decimal("69998"),
                    "index": Decimal("69997"),
                    "raw": {},
                },
            )(),
        )
        client.get_ticker = lambda inst_id: self.fail(f"should not call REST ticker for {inst_id}")  # type: ignore[method-assign]

        price = client.get_trigger_price("BTC-USDT-SWAP", "last", environment="demo")

        self.assertEqual(price, Decimal("70000"))
        self.assertEqual(watched, [("BTC-USDT-SWAP", "demo")])

    def test_get_trigger_price_falls_back_to_rest_when_cached_mark_is_missing(self) -> None:
        client = OkxRestClient()
        client.ensure_public_ws_market_watch = lambda inst_id, environment: None  # type: ignore[method-assign]
        client.get_cached_public_ticker = lambda inst_id, environment: (  # type: ignore[method-assign]
            5,
            type(
                "Ticker",
                (),
                {
                    "inst_id": inst_id,
                    "last": Decimal("70000"),
                    "bid": Decimal("69999"),
                    "ask": Decimal("70001"),
                    "mark": None,
                    "index": Decimal("69997"),
                    "raw": {},
                },
            )(),
        )
        client.get_ticker = lambda inst_id: type(  # type: ignore[method-assign]
            "Ticker",
            (),
            {
                "inst_id": inst_id,
                "last": Decimal("70000"),
                "bid": Decimal("69999"),
                "ask": Decimal("70001"),
                "mark": None,
                "index": Decimal("69997"),
                "raw": {},
            },
        )()
        client.get_mark_price = lambda inst_id: Decimal("69995")  # type: ignore[method-assign]

        price = client.get_trigger_price("BTC-USDT-SWAP", "mark", environment="live")

        self.assertEqual(price, Decimal("69995"))

    def test_get_trigger_price_uses_rest_when_dynamic_stop_cache_is_stale(self) -> None:
        client = OkxRestClient()
        client.ensure_public_ws_market_watch = lambda inst_id, environment: None  # type: ignore[method-assign]
        cached_ticker = type(
            "Ticker",
            (),
            {
                "inst_id": "ETH-USDT-SWAP",
                "last": Decimal("1900"),
                "bid": Decimal("1899"),
                "ask": Decimal("1901"),
                "mark": Decimal("1900"),
                "index": Decimal("1900"),
                "raw": {},
            },
        )()
        client.get_cached_public_ticker_with_age = lambda inst_id, environment: (  # type: ignore[method-assign]
            5,
            cached_ticker,
            3.1,
        )
        client.get_ticker = lambda inst_id: type(  # type: ignore[method-assign]
            "Ticker",
            (),
            {
                "inst_id": inst_id,
                "last": Decimal("1934"),
                "bid": Decimal("1933"),
                "ask": Decimal("1935"),
                "mark": Decimal("1934"),
                "index": Decimal("1934"),
                "raw": {},
            },
        )()

        price = client.get_trigger_price(
            "ETH-USDT-SWAP",
            "mark",
            environment="live",
            max_cached_age_seconds=3.0,
        )

        self.assertEqual(price, Decimal("1934"))

    def test_get_trigger_price_keeps_fresh_dynamic_stop_cache(self) -> None:
        client = OkxRestClient()
        client.ensure_public_ws_market_watch = lambda inst_id, environment: None  # type: ignore[method-assign]
        cached_ticker = type(
            "Ticker",
            (),
            {
                "inst_id": "ETH-USDT-SWAP",
                "last": Decimal("1934"),
                "bid": Decimal("1933"),
                "ask": Decimal("1935"),
                "mark": Decimal("1934"),
                "index": Decimal("1934"),
                "raw": {},
            },
        )()
        client.get_cached_public_ticker_with_age = lambda inst_id, environment: (  # type: ignore[method-assign]
            5,
            cached_ticker,
            0.2,
        )
        client.get_ticker = lambda inst_id: self.fail(f"should not call REST ticker for {inst_id}")  # type: ignore[method-assign]

        price = client.get_trigger_price(
            "ETH-USDT-SWAP",
            "mark",
            environment="live",
            max_cached_age_seconds=3.0,
        )

        self.assertEqual(price, Decimal("1934"))

    def test_get_public_ws_debug_status_reports_disabled_mode(self) -> None:
        client = OkxRestClient()

        with patch.dict("os.environ", {"QQOKX_PUBLIC_WS_ENABLED": "0"}):
            status = client.get_public_ws_debug_status(environment="live")

        self.assertFalse(status["enabled"])
        self.assertEqual(status["reason"], "disabled")

    def test_parse_order_result_merges_attach_algo_errors(self) -> None:
        client = OkxRestClient()
        payload = {
            "data": [
                {
                    "ordId": "",
                    "clOrdId": "x",
                    "sCode": "1",
                    "sMsg": "操作全部失败",
                    "attachAlgoOrds": [{"sCode": "59999", "sMsg": "子单说明"}],
                }
            ]
        }
        with self.assertRaises(OkxApiError) as ctx:
            client._parse_order_result(payload, empty_message="empty")
        msg = str(ctx.exception)
        self.assertIn("附带TP/SL", msg)
        self.assertIn("59999", msg)
        self.assertIn("子单说明", msg)
        self.assertIn("常见原因", msg)

    def test_parse_order_result_bulk_fail_appends_raw_data(self) -> None:
        client = OkxRestClient()
        payload = {
            "data": [{"ordId": "", "clOrdId": "c1", "sCode": "1", "sMsg": "操作全部失败"}]
        }
        with self.assertRaises(OkxApiError) as ctx:
            client._parse_order_result(payload, empty_message="e")
        msg = str(ctx.exception)
        self.assertIn("常见原因", msg)
        self.assertIn("data[0]=", msg)
        self.assertIn("c1", msg)

    def test_parse_order_result_accepts_integer_s_code(self) -> None:
        client = OkxRestClient()
        payload = {"data": [{"sCode": 1, "sMsg": "操作全部失败", "ordId": ""}]}
        with self.assertRaises(OkxApiError) as ctx:
            client._parse_order_result(payload, empty_message="e")
        self.assertEqual(ctx.exception.code, "1")

    def test_trade_order_request_log_fragment_includes_attach_tp_sl(self) -> None:
        frag = _okx_trade_order_request_log_fragment(
            {
                "instId": "BTC-USDT-SWAP",
                "tdMode": "cross",
                "side": "buy",
                "ordType": "limit",
                "px": "76000",
                "sz": "0.01",
                "attachAlgoOrds": [{"tpTriggerPx": "77000", "slTriggerPx": "75000", "slTriggerPxType": "last"}],
            }
        )
        self.assertIn("attach_tp_sl", frag)
        self.assertIn("77000", frag)

    def test_get_order_book_empty_payload_uses_readable_error_message(self) -> None:
        client = OkxRestClient()
        client._request = lambda *args, **kwargs: {"data": []}  # type: ignore[method-assign]

        with self.assertRaises(OkxApiError) as context:
            client.get_order_book("BTC-USDT-SWAP")

        self.assertEqual(str(context.exception), "OKX 未返回盘口：BTC-USDT-SWAP")

    def test_get_price_limit_parses_buy_and_sell_bands(self) -> None:
        client = OkxRestClient()
        client._request = lambda *args, **kwargs: {  # type: ignore[method-assign]
            "data": [
                {
                    "instId": "BTC-USD-260925",
                    "buyLmt": "60326.23",
                    "sellLmt": "59126.97",
                    "ts": "1710000000000",
                }
            ]
        }

        result = client.get_price_limit("BTC-USD-260925")

        assert result is not None
        self.assertEqual(result.inst_id, "BTC-USD-260925")
        self.assertEqual(result.buy_limit, Decimal("60326.23"))
        self.assertEqual(result.sell_limit, Decimal("59126.97"))
        self.assertEqual(result.ts, 1710000000000)

    def test_get_max_order_size_parses_buy_and_sell_limits(self) -> None:
        client = OkxRestClient()
        client._request = lambda *args, **kwargs: {  # type: ignore[method-assign]
            "data": [
                {
                    "instId": "BTC-USD-260925",
                    "ccy": "BTC",
                    "maxBuy": "8.2",
                    "maxSell": "20",
                }
            ]
        }

        result = client.get_max_order_size(
            Credentials(api_key="k", secret_key="s", passphrase="p"),
            environment="demo",
            inst_id="BTC-USD-260925",
            td_mode="cross",
        )

        assert result is not None
        self.assertEqual(result.inst_id, "BTC-USD-260925")
        self.assertEqual(result.ccy, "BTC")
        self.assertEqual(result.max_buy, Decimal("8.2"))
        self.assertEqual(result.max_sell, Decimal("20"))

    def test_parse_algo_order_item_uses_readable_source_label(self) -> None:
        client = OkxRestClient()

        parsed = client._parse_algo_order_item(
            {
                "instId": "BTC-USDT-SWAP",
                "instType": "SWAP",
                "side": "buy",
                "posSide": "long",
                "ordType": "conditional",
                "state": "live",
                "algoId": "123",
            },
            default_inst_type="SWAP",
        )

        self.assertEqual(parsed.source_kind, "algo")
        self.assertEqual(parsed.source_label, "算法委托")

    def test_amend_algo_order_posts_single_object_payload(self) -> None:
        client = OkxRestClient()
        captured: dict[str, object] = {}

        def _stub_request(method: str, path: str, params=None, body=None, **kwargs):
            captured["method"] = method
            captured["path"] = path
            captured["body"] = body
            captured["simulated"] = kwargs.get("simulated")
            return {
                "data": [
                    {
                        "algoId": "123",
                        "algoClOrdId": "algo-1",
                        "sCode": "0",
                        "sMsg": "",
                    }
                ]
            }

        client._request = _stub_request  # type: ignore[method-assign]
        result = client.amend_algo_order(
            Credentials(api_key="", secret_key="", passphrase=""),
            environment="demo",
            inst_id="BTC-USD-SWAP",
            algo_id="123",
            algo_cl_ord_id="algo-1",
            req_id="req-1",
            new_size=Decimal("2"),
            new_stop_loss_trigger_price=Decimal("72000.5"),
            new_stop_loss_trigger_price_type="last",
        )

        self.assertEqual(result.ord_id, "123")
        self.assertEqual(captured["method"], "POST")
        self.assertEqual(captured["path"], "/api/v5/trade/amend-algos")
        self.assertTrue(captured["simulated"])
        self.assertEqual(
            captured["body"],
            {
                "instId": "BTC-USD-SWAP",
                "algoId": "123",
                "algoClOrdId": "algo-1",
                "reqId": "req-1",
                "newSz": "2",
                "newSlTriggerPx": "72000.5",
                "newSlOrdPx": "-1",
                "newSlTriggerPxType": "last",
            },
        )

    def test_place_stop_loss_algo_order_posts_conditional_reduce_only_order(self) -> None:
        client = OkxRestClient()
        captured: dict[str, object] = {}

        def _stub_request(method: str, path: str, params=None, body=None, **kwargs):
            if path == "/api/v5/public/instruments":
                return {
                    "data": [
                        {
                            "instId": "BTC-USD-SWAP",
                            "instType": "SWAP",
                            "tickSz": "0.1",
                            "lotSz": "0.1",
                            "minSz": "0.1",
                            "state": "live",
                            "settleCcy": "BTC",
                            "ctVal": "100",
                            "ctMult": "1",
                            "ctValCcy": "USD",
                            "uly": "BTC-USD",
                            "instFamily": "BTC-USD",
                        }
                    ]
                }
            if path == "/api/v5/account/config":
                return {"data": [{"posMode": "long_short_mode"}]}
            captured["method"] = method
            captured["path"] = path
            captured["body"] = body
            captured["simulated"] = kwargs.get("simulated")
            return {
                "data": [
                    {
                        "algoId": "algo-1",
                        "algoClOrdId": "slg-1",
                        "sCode": "0",
                        "sMsg": "",
                    }
                ]
            }

        client._request = _stub_request  # type: ignore[method-assign]
        config = StrategyConfig(
            inst_id="BTC-USD-SWAP",
            trade_inst_id="BTC-USD-SWAP",
            local_tp_sl_inst_id="BTC-USD-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            tp_sl_mode="exchange",
            take_profit_mode="dynamic",
            risk_amount=Decimal("10"),
        )

        result = client.place_stop_loss_algo_order(
            Credentials(api_key="", secret_key="", passphrase=""),
            config,
            inst_id="BTC-USD-SWAP",
            side="sell",
            size=Decimal("0.1"),
            pos_side="long",
            stop_loss_trigger_price=Decimal("71000"),
            algo_cl_ord_id="slg-1",
        )

        self.assertEqual(result.ord_id, "algo-1")
        self.assertEqual(captured["method"], "POST")
        self.assertEqual(captured["path"], "/api/v5/trade/order-algo")
        self.assertTrue(captured["simulated"])
        self.assertEqual(
            captured["body"],
            {
                "instId": "BTC-USD-SWAP",
                "tdMode": "cross",
                "side": "sell",
                "ordType": "conditional",
                "sz": "0.1",
                "slTriggerPx": "71000",
                "slOrdPx": "-1",
                "slTriggerPxType": "last",
                "reduceOnly": True,
                "cxlOnClosePos": True,
                "tag": OKX_BROKER_TAG,
                "posSide": "long",
                "algoClOrdId": "slg-1",
            },
        )

    def test_place_market_order_can_attach_stop_without_take_profit(self) -> None:
        client = OkxRestClient()
        captured: dict[str, object] = {}

        def _stub_request(method: str, path: str, params=None, body=None, **kwargs):
            if path == "/api/v5/public/instruments":
                return {
                    "data": [
                        {
                            "instId": "BTC-USD-SWAP",
                            "instType": "SWAP",
                            "tickSz": "0.1",
                            "lotSz": "0.1",
                            "minSz": "0.1",
                            "state": "live",
                            "settleCcy": "BTC",
                            "ctVal": "100",
                            "ctMult": "1",
                            "ctValCcy": "USD",
                            "uly": "BTC-USD",
                            "instFamily": "BTC-USD",
                        }
                    ]
                }
            if path == "/api/v5/account/config":
                return {"data": [{"posMode": "long_short_mode"}]}
            captured["method"] = method
            captured["path"] = path
            captured["body"] = body
            return {
                "data": [
                    {
                        "ordId": "456",
                        "clOrdId": "entry-1",
                        "sCode": "0",
                        "sMsg": "",
                    }
                ]
            }

        client._request = _stub_request  # type: ignore[method-assign]
        config = StrategyConfig(
            inst_id="BTC-USD-SWAP",
            trade_inst_id="BTC-USD-SWAP",
            local_tp_sl_inst_id="BTC-USD-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            tp_sl_mode="exchange",
            take_profit_mode="dynamic",
            risk_amount=Decimal("10"),
        )
        plan = OrderPlan(
            inst_id="BTC-USD-SWAP",
            side="buy",
            pos_side="long",
            size=Decimal("0.1"),
            take_profit=Decimal("82000"),
            stop_loss=Decimal("71000"),
            entry_reference=Decimal("75000"),
            atr_value=Decimal("1000"),
            signal="long",
            candle_ts=1710000000000,
            tp_sl_inst_id="BTC-USD-SWAP",
            tp_sl_mode="exchange",
        )

        result = client.place_market_order(
            Credentials(api_key="", secret_key="", passphrase=""),
            config,
            plan,
            cl_ord_id="entry-1",
            include_take_profit=False,
            stop_loss_algo_cl_ord_id="stop-1",
        )

        self.assertEqual(result.ord_id, "456")
        self.assertEqual(captured["method"], "POST")
        self.assertEqual(captured["path"], "/api/v5/trade/order")
        self.assertEqual(
            captured["body"],
            {
                "instId": "BTC-USD-SWAP",
                "tdMode": "cross",
                "side": "buy",
                "ordType": "market",
                "sz": "0.1",
                "tag": OKX_BROKER_TAG,
                "attachAlgoOrds": [
                    {
                        "slTriggerPx": "71000",
                        "slOrdPx": "-1",
                        "slTriggerPxType": "last",
                        "attachAlgoClOrdId": "stop-1",
                    }
                ],
                "posSide": "long",
                "clOrdId": "entry-1",
            },
        )

    def test_place_limit_order_can_skip_attached_protection(self) -> None:
        client = OkxRestClient()
        captured: dict[str, object] = {}

        def _stub_request(method: str, path: str, params=None, body=None, **kwargs):
            if path == "/api/v5/public/instruments":
                return {
                    "data": [
                        {
                            "instId": "BTC-USD-SWAP",
                            "instType": "SWAP",
                            "tickSz": "0.1",
                            "lotSz": "0.1",
                            "minSz": "0.1",
                            "state": "live",
                            "settleCcy": "BTC",
                            "ctVal": "100",
                            "ctMult": "1",
                            "ctValCcy": "USD",
                            "uly": "BTC-USD",
                            "instFamily": "BTC-USD",
                        }
                    ]
                }
            if path == "/api/v5/account/config":
                return {"data": [{"posMode": "long_short_mode"}]}
            captured["method"] = method
            captured["path"] = path
            captured["body"] = body
            return {
                "data": [
                    {
                        "ordId": "789",
                        "clOrdId": "entry-2",
                        "sCode": "0",
                        "sMsg": "",
                    }
                ]
            }

        client._request = _stub_request  # type: ignore[method-assign]
        config = StrategyConfig(
            inst_id="BTC-USD-SWAP",
            trade_inst_id="BTC-USD-SWAP",
            local_tp_sl_inst_id="BTC-USD-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            tp_sl_mode="exchange",
            take_profit_mode="dynamic",
            risk_amount=Decimal("10"),
        )
        plan = OrderPlan(
            inst_id="BTC-USD-SWAP",
            side="buy",
            pos_side="long",
            size=Decimal("0.1"),
            take_profit=Decimal("82000"),
            stop_loss=Decimal("71000"),
            entry_reference=Decimal("75000"),
            atr_value=Decimal("1000"),
            signal="long",
            candle_ts=1710000000000,
            tp_sl_inst_id="BTC-USD-SWAP",
            tp_sl_mode="exchange",
        )

        result = client.place_limit_order(
            Credentials(api_key="", secret_key="", passphrase=""),
            config,
            plan,
            cl_ord_id="entry-2",
            include_attached_protection=False,
        )

        self.assertEqual(result.ord_id, "789")
        self.assertEqual(captured["method"], "POST")
        self.assertEqual(captured["path"], "/api/v5/trade/order")
        self.assertEqual(
            captured["body"],
            {
                "instId": "BTC-USD-SWAP",
                "tdMode": "cross",
                "side": "buy",
                "ordType": "limit",
                "px": "75000",
                "sz": "0.1",
                "tag": OKX_BROKER_TAG,
                "posSide": "long",
                "clOrdId": "entry-2",
            },
        )

    def test_place_trigger_limit_algo_order_posts_order_algo_with_trigger_above_entry_for_buy(self) -> None:
        client = OkxRestClient()
        captured: dict[str, object] = {}

        def _stub_request(method: str, path: str, params=None, body=None, **kwargs):
            if path == "/api/v5/public/instruments":
                return {
                    "data": [
                        {
                            "instId": "BTC-USD-SWAP",
                            "instType": "SWAP",
                            "tickSz": "0.1",
                            "lotSz": "0.1",
                            "minSz": "0.1",
                            "state": "live",
                            "settleCcy": "BTC",
                            "ctVal": "100",
                            "ctMult": "1",
                            "ctValCcy": "USD",
                            "uly": "BTC-USD",
                            "instFamily": "BTC-USD",
                        }
                    ]
                }
            if path == "/api/v5/account/config":
                return {"data": [{"posMode": "long_short_mode"}]}
            captured["method"] = method
            captured["path"] = path
            captured["body"] = body
            return {
                "data": [
                    {
                        "algoId": "algo-99",
                        "algoClOrdId": "a-1",
                        "sCode": "0",
                        "sMsg": "",
                    }
                ]
            }

        client._request = _stub_request  # type: ignore[method-assign]
        config = StrategyConfig(
            inst_id="BTC-USD-SWAP",
            trade_inst_id="BTC-USD-SWAP",
            local_tp_sl_inst_id="BTC-USD-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="mark",
            tp_sl_mode="exchange",
            take_profit_mode="dynamic",
            risk_amount=Decimal("10"),
        )
        plan = OrderPlan(
            inst_id="BTC-USD-SWAP",
            side="buy",
            pos_side="long",
            size=Decimal("0.1"),
            take_profit=Decimal("82000"),
            stop_loss=Decimal("71000"),
            entry_reference=Decimal("75000"),
            atr_value=Decimal("1000"),
            signal="long",
            candle_ts=1710000000000,
            tp_sl_inst_id="BTC-USD-SWAP",
            tp_sl_mode="exchange",
        )

        result = client.place_trigger_limit_algo_order(
            Credentials(api_key="", secret_key="", passphrase=""),
            config,
            plan,
            algo_cl_ord_id="a-1",
        )

        self.assertEqual(result.ord_id, "algo-99")
        self.assertEqual(captured["method"], "POST")
        self.assertEqual(captured["path"], "/api/v5/trade/order-algo")
        body = captured["body"]
        assert isinstance(body, dict)
        self.assertEqual(body["ordType"], "trigger")
        self.assertEqual(body["orderPx"], "75000")
        self.assertEqual(body["triggerPx"], "75000.1")
        self.assertEqual(body["triggerPxType"], "mark")
        self.assertEqual(body["advanceOrdType"], "fok")
        self.assertEqual(body["tag"], OKX_BROKER_TAG)
        self.assertEqual(len(body["attachAlgoOrds"]), 1)
        self.assertTrue(body["attachAlgoOrds"][0]["attachAlgoClOrdId"].startswith(CUSTOM_ORDER_ID_PREFIX))

        client.place_trigger_limit_algo_order(
            Credentials(api_key="", secret_key="", passphrase=""),
            config, plan, algo_cl_ord_id="a-2", trigger_price=Decimal("75300"), market_on_trigger=True,
        )
        market_body = captured["body"]
        self.assertEqual(market_body["ordType"], "trigger")
        self.assertEqual(market_body["triggerPx"], "75300")
        self.assertEqual(market_body["orderPx"], "-1")
        self.assertNotIn("advanceOrdType", market_body)

    def test_place_limit_net_mode_skips_pos_side_despite_launcher_long_short(self) -> None:
        """OKX net_mode 下发 posSide 会拒单；须以账户 /account/config 为准。"""
        client = OkxRestClient()
        captured: dict[str, object] = {}

        def _stub_request(method: str, path: str, params=None, body=None, **kwargs):
            if path == "/api/v5/public/instruments":
                return {
                    "data": [
                        {
                            "instId": "BTC-USD-SWAP",
                            "instType": "SWAP",
                            "tickSz": "0.1",
                            "lotSz": "0.1",
                            "minSz": "0.1",
                            "state": "live",
                            "settleCcy": "BTC",
                            "ctVal": "100",
                            "ctMult": "1",
                            "ctValCcy": "USD",
                            "uly": "BTC-USD",
                            "instFamily": "BTC-USD",
                        }
                    ]
                }
            if path == "/api/v5/account/config":
                return {"data": [{"posMode": "net_mode"}]}
            captured["method"] = method
            captured["path"] = path
            captured["body"] = body
            return {"data": [{"ordId": "n1", "sCode": "0", "sMsg": ""}]}

        client._request = _stub_request  # type: ignore[method-assign]
        config = StrategyConfig(
            inst_id="BTC-USD-SWAP",
            trade_inst_id="BTC-USD-SWAP",
            local_tp_sl_inst_id="BTC-USD-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("0.1"),
            trade_mode="isolated",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            tp_sl_mode="exchange",
            take_profit_mode="dynamic",
            risk_amount=Decimal("10"),
        )
        plan = OrderPlan(
            inst_id="BTC-USD-SWAP",
            side="buy",
            pos_side="long",
            size=Decimal("0.1"),
            take_profit=Decimal("82000"),
            stop_loss=Decimal("71000"),
            entry_reference=Decimal("75000"),
            atr_value=Decimal("1000"),
            signal="long",
            candle_ts=1710000000000,
            tp_sl_inst_id="BTC-USD-SWAP",
            tp_sl_mode="exchange",
        )
        client.place_limit_order(Credentials(api_key="", secret_key="", passphrase=""), config, plan, include_attached_protection=False)
        body = captured["body"]
        assert isinstance(body, dict)
        self.assertNotIn("posSide", body)
        self.assertEqual(body["ccy"], "BTC")
        self.assertEqual(body["tag"], OKX_BROKER_TAG)
        self.assertTrue(body["clOrdId"].startswith(CUSTOM_ORDER_ID_PREFIX))

        v2_config = replace(
            config,
            strategy_id="ema_dynamic_order_long",
            daily_filter_enabled=True,
            daily_filter_boundary="bjt_00",
            daily_filter_mode="close_vs_ma",
            daily_filter_scope="both",
            daily_filter_ma_type="ma",
            daily_filter_period=50,
        )
        credentials = Credentials(api_key="", secret_key="", passphrase="")
        captured.clear()
        with self.assertRaisesRegex(OkxApiError, "双向持仓"):
            client.place_limit_order(credentials, v2_config, plan, include_attached_protection=False)
        self.assertNotIn("path", captured)

    def test_place_simple_option_order_does_not_send_pos_side(self) -> None:
        client = OkxRestClient()
        captured: dict[str, object] = {}

        def _stub_request(method: str, path: str, params=None, body=None, **kwargs):
            captured["method"] = method
            captured["path"] = path
            captured["body"] = body
            return {"data": [{"ordId": "o1", "sCode": "0", "sMsg": ""}]}

        client._request = _stub_request  # type: ignore[method-assign]
        config = StrategyConfig(
            inst_id="BTC-USD-260515-81000-C",
            trade_inst_id="BTC-USD-260515-81000-C",
            local_tp_sl_inst_id="BTC-USD-260515-81000-C",
            bar="1H",
            ema_period=21,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="long_short",
            environment="demo",
            tp_sl_trigger_type="last",
            tp_sl_mode="exchange",
            take_profit_mode="dynamic",
            risk_amount=Decimal("10"),
        )

        client.place_simple_order(
            Credentials(api_key="", secret_key="", passphrase=""),
            config,
            inst_id="BTC-USD-260515-81000-C",
            side="buy",
            size=Decimal("1"),
            ord_type="limit",
            pos_side=None,
            price=Decimal("0.01"),
            cl_ord_id="test-option",
        )

        body = captured["body"]
        assert isinstance(body, dict)
        self.assertEqual("POST", captured["method"])
        self.assertEqual("/api/v5/trade/order", captured["path"])
        self.assertNotIn("posSide", body)

    def test_place_simple_spot_post_only_downgrades_to_limit_before_submit(self) -> None:
        client = OkxRestClient()
        requests: list[dict[str, object]] = []

        def _stub_request(method: str, path: str, params=None, body=None, **kwargs):
            if path == "/api/v5/public/instruments":
                return {
                    "data": [
                        {
                            "instId": "BTC-USDT",
                            "instType": "SPOT",
                            "tickSz": "0.1",
                            "lotSz": "0.00000001",
                            "minSz": "0.00000001",
                            "state": "live",
                            "settleCcy": "",
                            "ctVal": None,
                            "ctMult": None,
                            "ctValCcy": None,
                            "uly": "",
                            "instFamily": "",
                        }
                    ]
                }
            if path == "/api/v5/account/config":
                return {"data": [{"acctLv": "1", "posMode": "net_mode"}]}
            assert isinstance(body, dict)
            requests.append(dict(body))
            return {"data": [{"ordId": "o2", "sCode": "0", "sMsg": ""}]}

        client._request = _stub_request  # type: ignore[method-assign]
        config = StrategyConfig(
            inst_id="BTC-USDT",
            trade_inst_id="BTC-USDT",
            local_tp_sl_inst_id="BTC-USDT",
            bar="1H",
            ema_period=21,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="last",
            tp_sl_mode="exchange",
            take_profit_mode="dynamic",
            risk_amount=Decimal("10"),
        )

        result = client.place_simple_order(
            Credentials(api_key="", secret_key="", passphrase=""),
            config,
            inst_id="BTC-USDT",
            side="buy",
            size=Decimal("0.1"),
            ord_type="post_only",
            price=Decimal("60000"),
            cl_ord_id="test-spot-post-only",
        )

        self.assertEqual(result.ord_id, "o2")
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0]["ordType"], "limit")
        self.assertEqual(requests[0]["tdMode"], "cash")

    def test_place_simple_spot_uses_cross_td_mode_for_portfolio_margin(self) -> None:
        client = OkxRestClient()
        requests: list[dict[str, object]] = []

        def _stub_request(method: str, path: str, params=None, body=None, **kwargs):
            if path == "/api/v5/public/instruments":
                return {
                    "data": [
                        {
                            "instId": "BTC-USDT",
                            "instType": "SPOT",
                            "tickSz": "0.1",
                            "lotSz": "0.00000001",
                            "minSz": "0.00000001",
                            "state": "live",
                            "settleCcy": "",
                            "ctVal": None,
                            "ctMult": None,
                            "ctValCcy": None,
                            "uly": "",
                            "instFamily": "",
                        }
                    ]
                }
            if path == "/api/v5/account/config":
                return {"data": [{"acctLv": "4", "posMode": "net_mode"}]}
            assert isinstance(body, dict)
            requests.append(dict(body))
            return {"data": [{"ordId": "o3", "sCode": "0", "sMsg": ""}]}

        client._request = _stub_request  # type: ignore[method-assign]
        config = StrategyConfig(
            inst_id="BTC-USDT",
            trade_inst_id="BTC-USDT",
            local_tp_sl_inst_id="BTC-USDT",
            bar="1H",
            ema_period=21,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="last",
            tp_sl_mode="exchange",
            take_profit_mode="dynamic",
            risk_amount=Decimal("10"),
        )

        result = client.place_simple_order(
            Credentials(api_key="", secret_key="", passphrase=""),
            config,
            inst_id="BTC-USDT",
            side="buy",
            size=Decimal("0.1"),
            ord_type="limit",
            price=Decimal("60000"),
            cl_ord_id="test-spot-cross-mode",
        )

        self.assertEqual(result.ord_id, "o3")
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0]["ordType"], "limit")
        self.assertEqual(requests[0]["tdMode"], "cross")

    def test_place_simple_spot_market_buy_uses_base_ccy_size_semantics(self) -> None:
        client = OkxRestClient()
        requests: list[dict[str, object]] = []

        def _stub_request(method: str, path: str, params=None, body=None, **kwargs):
            if path == "/api/v5/public/instruments":
                return {
                    "data": [
                        {
                            "instId": "BTC-USDT",
                            "instType": "SPOT",
                            "tickSz": "0.1",
                            "lotSz": "0.00000001",
                            "minSz": "0.00000001",
                            "state": "live",
                            "settleCcy": "",
                            "ctVal": None,
                            "ctMult": None,
                            "ctValCcy": None,
                            "uly": "",
                            "instFamily": "",
                        }
                    ]
                }
            if path == "/api/v5/account/config":
                return {"data": [{"acctLv": "4", "posMode": "net_mode"}]}
            assert isinstance(body, dict)
            requests.append(dict(body))
            return {"data": [{"ordId": "o4", "sCode": "0", "sMsg": ""}]}

        client._request = _stub_request  # type: ignore[method-assign]
        config = StrategyConfig(
            inst_id="BTC-USDT",
            trade_inst_id="BTC-USDT",
            local_tp_sl_inst_id="BTC-USDT",
            bar="1H",
            ema_period=21,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="last",
            tp_sl_mode="exchange",
            take_profit_mode="dynamic",
            risk_amount=Decimal("10"),
        )

        result = client.place_simple_order(
            Credentials(api_key="", secret_key="", passphrase=""),
            config,
            inst_id="BTC-USDT",
            side="buy",
            size=Decimal("0.02"),
            ord_type="market",
            cl_ord_id="test-spot-market-buy",
        )

        self.assertEqual(result.ord_id, "o4")
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0]["tdMode"], "cross")
        self.assertEqual(requests[0]["tgtCcy"], "base_ccy")

    def test_place_simple_reduce_only_keeps_short_pos_side_when_account_is_long_short(self) -> None:
        client = OkxRestClient()
        client.get_ticker = lambda inst_id: self._ticker(inst_id, "80000")  # type: ignore[method-assign]
        captured: dict[str, object] = {}

        def _stub_request(method: str, path: str, params=None, body=None, **kwargs):
            if path == "/api/v5/public/instruments":
                return {
                    "data": [
                        {
                            "instId": "BTC-USD-260626",
                            "instType": "FUTURES",
                            "tickSz": "0.1",
                            "lotSz": "1",
                            "minSz": "1",
                            "state": "live",
                            "settleCcy": "BTC",
                            "ctVal": "100",
                            "ctMult": "1",
                            "ctValCcy": "USD",
                            "uly": "BTC-USD",
                            "instFamily": "BTC-USD",
                        }
                    ]
                }
            if path == "/api/v5/account/config":
                return {"data": [{"posMode": "long_short_mode"}]}
            captured["method"] = method
            captured["path"] = path
            captured["body"] = body
            return {"data": [{"ordId": "r1", "sCode": "0", "sMsg": ""}]}

        client._request = _stub_request  # type: ignore[method-assign]
        config = StrategyConfig(
            inst_id="BTC-USD-260626",
            trade_inst_id="BTC-USD-260626",
            local_tp_sl_inst_id="BTC-USD-260626",
            bar="1H",
            ema_period=21,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="last",
            tp_sl_mode="exchange",
            take_profit_mode="dynamic",
            risk_amount=Decimal("10"),
        )

        client.place_simple_order(
            Credentials(api_key="", secret_key="", passphrase=""),
            config,
            inst_id="BTC-USD-260626",
            side="buy",
            size=Decimal("1"),
            ord_type="market",
            pos_side="short",
            reduce_only=True,
        )

        body = captured["body"]
        assert isinstance(body, dict)
        self.assertEqual(body["side"], "buy")
        self.assertEqual(body["posSide"], "short")
        self.assertTrue(body["reduceOnly"])

    def test_place_simple_reduce_only_requires_pos_side_when_account_is_long_short(self) -> None:
        client = OkxRestClient()
        captured: dict[str, object] = {}

        def _stub_request(method: str, path: str, params=None, body=None, **kwargs):
            if path == "/api/v5/public/instruments":
                return {
                    "data": [
                        {
                            "instId": "BTC-USD-260626",
                            "instType": "FUTURES",
                            "tickSz": "0.1",
                            "lotSz": "1",
                            "minSz": "1",
                            "state": "live",
                            "settleCcy": "BTC",
                            "ctVal": "100",
                            "ctMult": "1",
                            "ctValCcy": "USD",
                            "uly": "BTC-USD",
                            "instFamily": "BTC-USD",
                        }
                    ]
                }
            if path == "/api/v5/account/config":
                return {"data": [{"posMode": "long_short_mode"}]}
            captured["method"] = method
            captured["path"] = path
            captured["body"] = body
            return {"data": [{"ordId": "r1", "sCode": "0", "sMsg": ""}]}

        client._request = _stub_request  # type: ignore[method-assign]
        config = StrategyConfig(
            inst_id="BTC-USD-260626",
            trade_inst_id="BTC-USD-260626",
            local_tp_sl_inst_id="BTC-USD-260626",
            bar="1H",
            ema_period=21,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="last",
            tp_sl_mode="exchange",
            take_profit_mode="dynamic",
            risk_amount=Decimal("10"),
        )

        with self.assertRaises(OkxApiError) as ctx:
            client.place_simple_order(
                Credentials(api_key="", secret_key="", passphrase=""),
                config,
                inst_id="BTC-USD-260626",
                side="buy",
                size=Decimal("1"),
                ord_type="market",
                reduce_only=True,
            )

        self.assertIn("reduceOnly", str(ctx.exception))
        self.assertIn("posSide", str(ctx.exception))
        self.assertNotEqual(captured.get("path"), "/api/v5/trade/order")

    def test_place_stop_loss_algo_order_requires_pos_side_when_account_is_long_short(self) -> None:
        client = OkxRestClient()
        captured: dict[str, object] = {}

        def _stub_request(method: str, path: str, params=None, body=None, **kwargs):
            if path == "/api/v5/public/instruments":
                return {
                    "data": [
                        {
                            "instId": "ETH-USDT-SWAP",
                            "instType": "SWAP",
                            "tickSz": "0.01",
                            "lotSz": "0.01",
                            "minSz": "0.01",
                            "state": "live",
                            "settleCcy": "USDT",
                            "ctVal": None,
                            "ctMult": None,
                            "ctValCcy": None,
                            "uly": "ETH-USDT",
                            "instFamily": "ETH-USDT",
                        }
                    ]
                }
            if path == "/api/v5/account/config":
                return {"data": [{"posMode": "long_short_mode"}]}
            captured["method"] = method
            captured["path"] = path
            captured["body"] = body
            return {"data": [{"algoId": "a1", "sCode": "0", "sMsg": ""}]}

        client._request = _stub_request  # type: ignore[method-assign]
        config = StrategyConfig(
            inst_id="ETH-USDT-SWAP",
            trade_inst_id="ETH-USDT-SWAP",
            local_tp_sl_inst_id="ETH-USDT-SWAP",
            bar="1H",
            ema_period=21,
            atr_period=14,
            atr_stop_multiplier=Decimal("2"),
            atr_take_multiplier=Decimal("4"),
            order_size=Decimal("1"),
            trade_mode="cross",
            signal_mode="long_only",
            position_mode="net",
            environment="demo",
            tp_sl_trigger_type="mark",
            tp_sl_mode="exchange",
            take_profit_mode="dynamic",
            risk_amount=Decimal("10"),
        )

        with self.assertRaises(OkxApiError) as ctx:
            client.place_stop_loss_algo_order(
                Credentials(api_key="", secret_key="", passphrase=""),
                config,
                inst_id="ETH-USDT-SWAP",
                side="sell",
                size=Decimal("0.01"),
                pos_side=None,
                stop_loss_trigger_price=Decimal("2300"),
            )

        self.assertIn("reduceOnly", str(ctx.exception))
        self.assertIn("posSide", str(ctx.exception))
        self.assertNotEqual(captured.get("path"), "/api/v5/trade/order-algo")

    def test_request_uses_code_when_okx_error_message_is_empty(self) -> None:
        client = OkxRestClient()

        class _StubResponse:
            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                return False

            @staticmethod
            def read() -> bytes:
                return b'{"code":"51000","msg":"","data":[]}'

        with patch("okx_quant.okx_client.request.urlopen", return_value=_StubResponse()):
            with self.assertRaises(OkxApiError) as context:
                client._request(
                    "GET",
                    "/api/v5/account/config",
                    auth=True,
                    credentials=Credentials(api_key="key", secret_key="secret", passphrase="pass"),
                    simulated=True,
                )

        self.assertEqual(context.exception.code, "51000")
        self.assertEqual(str(context.exception), "OKX API 错误 code=51000")

    def test_order_failure_preserves_matching_item_code_from_exchange(self) -> None:
        client = OkxRestClient()
        failed = {"code": "1", "msg": "操作全部失败", "data": [
            {"ordId": "", "clOrdId": "RRfixture", "sCode": "51046", "sMsg": "止盈价格应高于开仓价格"},
        ]}
        response = MagicMock()
        response.__enter__.return_value.read.return_value = json.dumps(failed).encode()
        with patch("okx_quant.okx_client.request.urlopen", return_value=response):
            with self.assertRaises(OkxApiError) as context:
                client._request("POST", "/api/v5/trade/order", body={"clOrdId": "RRfixture"})
            self.assertEqual(context.exception.code, "1")
            self.assertEqual(context.exception.order_code, "51046")
            self.assertIn("止盈价格应高于开仓价格", str(context.exception))
            with self.assertRaises(OkxApiError) as mismatch:
                client._request("POST", "/api/v5/trade/order", body={"clOrdId": "OtherFixture"})
            self.assertIsNone(mismatch.exception.order_code)

    def test_request_wraps_remote_disconnected_as_okx_api_error(self) -> None:
        client = OkxRestClient()

        with patch(
            "okx_quant.okx_client.request.urlopen",
            side_effect=http.client.RemoteDisconnected("Remote end closed connection without response"),
        ):
            with self.assertRaises(OkxApiError) as context:
                client._request("GET", "/api/v5/public/instruments")

        self.assertEqual(
            str(context.exception),
            "\u7f51\u7edc\u9519\u8bef\uff1aRemote end closed connection without response",
        )

    def test_get_account_bills_history_parses_funding_fee_bill(self) -> None:
        client = OkxRestClient()
        client._fetch_account_bill_history = lambda **kwargs: [  # type: ignore[method-assign]
            {
                "billId": "9001",
                "ts": "1713863360000",
                "instId": "ETH-USDT-SWAP",
                "instType": "SWAP",
                "type": "8",
                "subType": "173",
                "pnl": "-0.01",
                "balChg": "-0.01",
                "ccy": "USDT",
                "ordId": "2001",
                "tradeId": "3001",
            }
        ]

        items = client.get_account_bills_history(
            Credentials(api_key="", secret_key="", passphrase=""),
            environment="demo",
            inst_types=("SWAP",),
            limit=20,
        )

        self.assertEqual(len(items), 1)
        self.assertEqual(items[0].bill_id, "9001")
        self.assertEqual(items[0].bill_sub_type, "173")
        self.assertEqual(items[0].amount, Decimal("-0.01"))
        self.assertEqual(items[0].currency, "USDT")

    def test_area_shape_demo_limit_entry_attaches_last_stop_and_fixed_take_profit(self) -> None:
        client = OkxRestClient()
        inst_id = "BTC-USDT-SWAP"
        instrument = Instrument(
            inst_id=inst_id, inst_type="SWAP", tick_size=Decimal("0.1"),
            lot_size=Decimal("0.01"), min_size=Decimal("0.01"), state="live",
            settle_ccy="USDT", ct_val=Decimal("0.01"), ct_mult=Decimal("1"), ct_val_ccy="BTC",
        )
        client.get_area_shape_instrument = lambda requested: instrument  # type: ignore[method-assign]
        client._derivative_order_pos_side = lambda *args, plan_pos_side: "long"  # type: ignore[method-assign]
        client._enforce_order_size_safety_limit = MagicMock()  # type: ignore[method-assign]
        captured: dict[str, object] = {}

        def _stub_request(method: str, path: str, params=None, body=None, **kwargs):
            captured.update(method=method, path=path, body=body, kwargs=kwargs)
            return {"data": [{"ordId": "limit-1", "clOrdId": "entry1", "sCode": "0", "sMsg": ""}]}

        client._request = _stub_request  # type: ignore[method-assign]
        config = self._strategy_config(inst_id)
        config = StrategyConfig(**{**config.__dict__, "trade_mode": "isolated"})

        result = client.place_area_shape_demo_limit_entry(
            Credentials(api_key="key", secret_key="secret", passphrase="pass"), config,
            inst_id=inst_id, side="buy", size=Decimal("0.02"),
            limit_price=Decimal("75000.1"), stop_price=Decimal("74000.1"),
            client_order_id="entry1", stop_algo_client_order_id="stop1",
            take_profit_price=Decimal("76000.1"),
        )

        self.assertEqual(result.ord_id, "limit-1")
        self.assertEqual(captured["method"], "POST")
        self.assertEqual(captured["path"], "/api/v5/trade/order")
        body = captured["body"]
        assert isinstance(body, dict)
        self.assertEqual(body["ordType"], "limit")
        self.assertEqual(body["px"], "75000.1")
        self.assertEqual(body["sz"], "0.02")
        self.assertEqual(body["posSide"], "long")
        self.assertEqual(body["ccy"], "USDT")
        self.assertEqual(body["attachAlgoOrds"], [{
            "attachAlgoClOrdId": "stop1", "slTriggerPx": "74000.1",
            "slOrdPx": "-1", "slTriggerPxType": "last",
            "tpTriggerPx": "76000.1", "tpOrdPx": "-1", "tpTriggerPxType": "last",
        }])
        self.assertTrue(captured["kwargs"]["simulated"])
        client._enforce_order_size_safety_limit.assert_called_once()

    def test_area_shape_demo_limit_entry_rejects_live_and_off_tick_prices(self) -> None:
        client = OkxRestClient()
        instrument = Instrument(
            inst_id="BTC-USDT-SWAP", inst_type="SWAP", tick_size=Decimal("0.1"),
            lot_size=Decimal("0.01"), min_size=Decimal("0.01"), state="live",
            settle_ccy="USDT", ct_val=Decimal("0.01"), ct_mult=Decimal("1"), ct_val_ccy="BTC",
        )
        client.get_area_shape_instrument = lambda requested: instrument  # type: ignore[method-assign]
        client._derivative_order_pos_side = lambda *args, plan_pos_side: "long"  # type: ignore[method-assign]
        client._enforce_order_size_safety_limit = MagicMock()  # type: ignore[method-assign]
        client._request = MagicMock(return_value={"data": []})  # type: ignore[method-assign]
        credentials = Credentials(api_key="key", secret_key="secret", passphrase="pass")
        config = self._strategy_config(instrument.inst_id)
        kwargs = dict(
            inst_id=instrument.inst_id, side="buy", size=Decimal("0.01"),
            limit_price=Decimal("75000"), stop_price=Decimal("74000"),
            client_order_id="entry1", stop_algo_client_order_id="stop1",
        )

        with self.assertRaises(PermissionError):
            client.place_area_shape_demo_limit_entry(credentials, StrategyConfig(
                **{**config.__dict__, "environment": "live"}
            ), **kwargs)
        with self.assertRaisesRegex(ValueError, "tickSz"):
            client.place_area_shape_demo_limit_entry(credentials, config, **{
                **kwargs, "limit_price": Decimal("75000.05"),
            })
        client._request.assert_not_called()
