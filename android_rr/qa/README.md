# Native order offline contract checks

Run from the repository root in PowerShell:

```powershell
& .\android_rr\qa\run_offline_qa.ps1
```

The script compiles all production Java sources against the local Android 35 SDK. It then compiles and runs the production `RrOrder` helper with the small test-only `org.json` implementation, covering HMAC signing, decimal lot sizing, and limit order/attached exit payloads. Finally it runs Node source-contract checks for transport, preview binding, ambiguous-result recovery, and the actual UI bridge names. It makes no network request and has no credentials or order side effects.

The Android UI, Keystore, and JSON portions are compile-checked but not executed on a JVM. Precision and direction rules are contract-checked against production source; the mock does not invoke production order submission and cannot create or verify a real OKX order.
