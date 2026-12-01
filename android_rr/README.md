# QQOKX RR Android companion

The app reads ticker, mark price, and confirmed candlesticks directly from OKX public REST endpoints; public market data requires no API key. To view positions or submit a limit order, connect the authenticated Demo API. The app does not store OKX exchange credentials. Run the local desktop service with an explicit credential profile set to Demo and expose it only over HTTPS with a high entropy `QQOKX_MOBILE_TOKEN`.

Example (PowerShell):

```powershell
$env:QQOKX_MOBILE_DEMO_PROFILE = 'your-demo-profile'
$env:QQOKX_MOBILE_TOKEN = 'replace-with-a-random-32-plus-character-token'
python -m okx_quant.mobile_rr_server --host 0.0.0.0 --port 8787 --cert .\server.crt --key .\server.key
```

Only USDT settled linear swap limit orders are accepted. Quantity is estimated from risk divided by price-to-stop loss and contract value, rounded down to the exchange lot size. Fees, funding, execution slippage, and gap risk are not included in that estimate. The server places an OKX limit order with attached TP/SL and stores request IDs / client order IDs in SQLite for idempotency and status lookup.

The Android page stores only the API URL and bearer token in WebView local storage. Never connect over plain HTTP on a shared network. Public market data remains available without the Demo service; positions, risk preview, and order submission require that service. Network failures never fall back to sample prices or candles.
