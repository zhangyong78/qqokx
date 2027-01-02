// Offline source contracts complement the production RrOrder JVM harness.
// No credentials, network, emulator, or real orders are used.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const base = path.join(__dirname, '../app/src/main');
const client = fs.readFileSync(path.join(base, 'java/com/qqokx/rr/NativeOkxClient.java'), 'utf8');
const order = fs.readFileSync(path.join(base, 'java/com/qqokx/rr/RrOrder.java'), 'utf8');
const activity = fs.readFileSync(path.join(base, 'java/com/qqokx/rr/MainActivity.java'), 'utf8');
const credentials = fs.readFileSync(path.join(base, 'java/com/qqokx/rr/SecureCredentialStore.java'), 'utf8');

test('native trading transport pins official host and rejects redirects', () => {
  assert.match(client, /HOST\s*=\s*"https:\/\/www\.okx\.com"/);
  assert.match(client, /HttpsURLConnection/);
  assert.match(client, /setInstanceFollowRedirects\(false\)/);
  assert.match(client, /code\s*>=\s*300\s*&&\s*code\s*<\s*400/);
});

test('production order helper signs OKX prehash and builds fixed last-trigger exits', () => {
  assert.match(order, /timestamp\s*\+\s*method\s*\+\s*path\s*\+\s*body/);
  assert.match(order, /HmacSHA256/);
  assert.match(order, /"triggerPxType",\s*"last"/);
  assert.match(order, /"orderPx",\s*"-1"/);
  assert.match(order, /"last"/);
  assert.match(order, /"-1"/);
  assert.match(order, /"ordType",\s*"trigger"/);
  assert.doesNotMatch(order, /"advanceOrdType"/);
  assert.match(client, /triggerCancelDraft/);
  assert.match(client, /previewTriggerCancel/);
  assert.match(client, /triggerOrderStatus/);
  const send=client.slice(client.indexOf('private void send(JSONObject plan'),client.indexOf('private JSONObject query(JSONObject args'));
  assert.match(send, /RrOrder\.entryType\(/);
  assert.match(send, /request\("POST",RrOrder\.submitPath\(type\),payload,current\)/);
});

test('risk sizing uses decimal lot math and instrument limits', () => {
  assert.match(order, /RoundingMode\.DOWN/);
  assert.match(order, /lotRisk\s*=\s*distance\.multiply\(ct\)\.multiply\(mult\)\.multiply\(lot\)/);
  assert.match(order, /size\.compareTo\(min\)/);
  assert.match(order, /size\.compareTo\(max\)/);
  assert.match(client, /remainder\(tick\)/);
  assert.match(client, /substring\(0,\s*inst\.length\(\)\s*-\s*10\)/);
  assert.match(client, /spec\.getString\("ctValCcy"\)/);
});

test('preview is short lived and bound to one account before the native confirmation', () => {
  assert.match(client, /draftAccount/);
  assert.match(client, /draftTime/);
  assert.match(client, /120000/);
  assert.match(client, /draft = null/);
  assert.match(client, /scope\(key\)/);
  assert.match(client, /save\(account,record\)/);
  assert.match(client, /setPositiveButton\("提交实盘委托"/);
  assert.match(client, /credentials\.read\(\)/);
});

test('ambiguous OKX results stay unknown and never trigger an automatic resend', () => {
  for (const code of ['50004', '50026', '51603']) assert.ok(client.includes('"' + code + '"'), code);
  assert.match(client, /e\.uncertain\s*\?\s*"unknown"/);
  assert.match(client, /上一笔提交结果待核实/);
  assert.match(client, /case "queryOrder"/);
  assert.match(client, /Recovery uses this same ID for GET only/);
  assert.match(client, /get\("\/api\/v5\/trade\/order\?instId="\+encode\(inst\)/);
});

test('activity shutdown drains accepted worker tasks and credentials are not backed up', () => {
  assert.match(client, /worker\.shutdown\(\)/);
  assert.doesNotMatch(client, /shutdownNow\(\)/);
  assert.match(activity, /trading\.close\(\)/);
  const manifest = fs.readFileSync(path.join(base, 'AndroidManifest.xml'), 'utf8');
  assert.match(manifest, /android:allowBackup="false"/);
});

test('bundled terminal uses the native asynchronous bridge methods', () => {
  const js = fs.readFileSync(path.join(base, 'assets/terminal.js'), 'utf8');
  const names = ['previewLimitOrder', 'submitLimitOrder', 'getPositions', 'getTodayOrders', 'getInstrumentOrders', 'getLastOrder', 'queryOrder'];
  for (const name of names) {
    assert.ok(js.includes("native('" + name + "'"), 'UI native dispatch ' + name);
    assert.ok(client.includes('case "' + name + '"'), 'native dispatcher case ' + name);
  }
  assert.match(js, /window\.AndroidTrading\.invoke\(id, method, JSON\.stringify\(args\)\)/);
  assert.match(js, /window\.onTradingResponse = \(id, raw\)/);
  assert.match(activity, /addJavascriptInterface\(trading,"AndroidTrading"\)/);
  assert.match(activity, /setAllowFileAccess\(false\)/);
  assert.match(activity, /appassets\.androidplatform\.net/);
});

test('order management submits only operations on the original order', () => {
  const panel = fs.readFileSync(path.join(base, 'assets/order-management.js'), 'utf8');
  for (const name of ['previewOrderAction', 'confirmOrderAction', 'getOrderFollow', 'stopOrderFollow']) {
    assert.ok(panel.includes("'" + name + "'"), 'order panel bridge ' + name);
    assert.ok(client.includes('case "' + name + '"'), 'native order bridge ' + name);
  }
  assert.match(client, /"\/api\/v5\/trade\/amend-order"/);
  assert.match(client, /"\/api\/v5\/trade\/cancel-order"/);
  assert.match(client, /\.put\("cxlOnFail",\s*false\)/);
  assert.match(activity, /trading\.setForeground\(false\)/);
});

test('positions expose all products and validate scoped derivatives lookups', () => {
  assert.match(client, /case "getPositions": return get\("\/api\/v5\/account\/positions",key\)/);
  assert.match(client, /case "getInstrumentPositions": \{/);
  assert.match(client, /inst\.matches\("\[A-Za-z0-9\._-\]\{1,45\}-USDT-SWAP"\)/);
  assert.match(client, /positions\?instType="\+type\+"&instId="\+encode\(inst\)/);
  assert.doesNotMatch(client, /case "getOptionPositions"/);
});

test('account balance and recent orders remain signed read-only routes', () => {
  assert.match(client, /case "getAccountBalance": return get\("\/api\/v5\/account\/balance",key\)/);
  assert.match(client, /case "getRecentOrders": return get\("\/api\/v5\/trade\/orders-pending\?instType=SWAP",key\)/);
  assert.match(client, /private JSONObject get\(String path,JSONObject key\).*?request\("GET",path,null,key\)/s);
  assert.doesNotMatch(client, /\/api\/v5\/trade\/order.*OPTION/);
});

test('credential changes notify the UI separately from order state changes', () => {
  assert.match(client, /window\.onTradingCredentialsChanged && window\.onTradingCredentialsChanged\(\)/);
  assert.match(client, /"getActiveAccount"/);
  assert.match(client, /args\.optLong\("accountRevision"/);
  assert.match(client, /draftRevision\s*!=\s*accountRevision/);
  assert.match(client, /confirmRevision\s*!=\s*accountRevision/);
  assert.match(client, /"accountName"/);
});

test('multiple profiles retain the original Keystore and migrate existing encrypted credentials', () => {
  assert.match(credentials, /"qqokx_native_api_credentials_v1"/);
  assert.match(credentials, /getSharedPreferences\("native_okx_credentials"/);
  assert.match(credentials, /Cipher\.getInstance\("AES\/GCM\/NoPadding"\)/);
  assert.match(credentials, /\.remove\("iv"\)\.remove\("data"\)/);
  assert.match(credentials, /void select\(String id\)/);
  assert.match(credentials, /void remove\(String id\)/);
});
