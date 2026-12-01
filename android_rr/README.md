# QQOKX RR Android companion

The app supports offline preview using the bundled sample page, or a connected authenticated Demo API. It does not store OKX credentials. For API access, run the local desktop service with an explicit credential profile set to Demo and expose it only over HTTPS with a high entropy `QQOKX_MOBILE_TOKEN`.

Example (PowerShell):

```powershell
$env:QQOKX_MOBILE_DEMO_PROFILE = 'your-demo-profile'
$env:QQOKX_MOBILE_TOKEN = 'replace-with-a-random-32-plus-character-token'
python -m okx_quant.mobile_rr_server --host 0.0.0.0 --port 8787 --cert .\server.crt --key .\server.key
```

Only USDT settled linear swap limit orders are accepted. Quantity is estimated from risk divided by price-to-stop loss and contract value, rounded down to the exchange lot size. Fees, funding, execution slippage, and gap risk are not included in that estimate. The server places an OKX limit order with attached TP/SL and stores request IDs / client order IDs in SQLite for idempotency and status lookup.

The Android page stores only the API URL and bearer token in WebView local storage. Never connect over plain HTTP on a shared network. Offline mode remains sample data and never submits an order.
