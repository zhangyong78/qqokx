package com.qqokx.rr;

import android.app.AlertDialog;
import android.content.SharedPreferences;
import android.os.SystemClock;
import android.text.InputType;
import android.view.WindowManager;
import android.webkit.JavascriptInterface;
import android.widget.EditText;
import android.widget.LinearLayout;
import android.widget.TextView;
import android.widget.Toast;
import java.io.BufferedReader;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import javax.net.ssl.HttpsURLConnection;
import org.json.JSONArray;
import org.json.JSONObject;

public final class NativeOkxClient {
    private static final String HOST = "https://www.okx.com";
    private final MainActivity activity;
    private final SecureCredentialStore credentials;
    private final SharedPreferences journal;
    // Signing, key changes, preparation and POST are serialized to one account context.
    private final ExecutorService worker = Executors.newSingleThreadExecutor();
    private long timeOffset, timeChecked;
    private JSONObject draft;
    private String draftAccount;
    private String draftName;
    private long draftRevision;
    private volatile long accountRevision = 1;
    private long draftTime;

    NativeOkxClient(MainActivity activity) {
        this.activity = activity;
        credentials = new SecureCredentialStore(activity);
        journal = activity.getSharedPreferences("rr_live_journal_v2", 0);
    }

    void close() {
        // Graceful shutdown drains accepted work; never interrupt an order POST already in flight.
        worker.shutdown();
    }

    @JavascriptInterface public void invoke(String id, String method, String args) {
        if (id == null || !id.matches("[A-Za-z0-9_-]{1,64}")) return;
        try { worker.execute(() -> {
            JSONObject result;
            try {result = dispatch(method, new JSONObject(args));}
            catch (Exception e) {result = error(e);}
            String script = "window.onTradingResponse(" + JSONObject.quote(id) + "," +
                JSONObject.quote(result.toString()) + ")";
            activity.evaluateTradingCallback(script);
        }); } catch (java.util.concurrent.RejectedExecutionException ignored) { }
    }

    private JSONObject dispatch(String method, JSONObject args) throws Exception {
        if ("getActiveAccount".equals(method)) return ok().put("name",credentials.activeName())
            .put("configured",credentials.read()!=null).put("revision",accountRevision);
        if ("previewLimitOrder".equals(method) || "submitLimitOrder".equals(method) || "getPositionFees".equals(method)) {
            if (!args.has("accountRevision") || args.optLong("accountRevision",-1)!=accountRevision)
                throw new IllegalStateException("账户状态已变化，请刷新后重试");
        }
        JSONObject key = credentials.read();
        if (key == null) throw new IllegalStateException("请先在设置中配置 OKX API 凭据");
        String account = scope(key);
        switch (method) {
            case "getStatus":
                JSONObject config = accountConfig(key);
                return ok().put("posMode", config.getString("posMode")).put("accountMode", config.optString("acctLv")).put("perm",config.optString("perm"));
            case "getPositions": return get("/api/v5/account/positions",key);
            case "getInstrumentPositions": {
                String inst=args.getString("instId");
                if(!inst.matches("[A-Za-z0-9._-]{1,45}-USDT-SWAP"))
                    throw new IllegalArgumentException("只支持标准 USDT SWAP 合约代码");
                return get("/api/v5/account/positions?instType=SWAP&instId="+encode(inst),key);
            }
            case "getAccountBalance": return get("/api/v5/account/balance",key);
            case "getPositionFees": return positionFees(args, key);
            case "getRecentOrders": return get("/api/v5/trade/orders-pending?instType=SWAP",key);
            case "getLastOrder": return ok().put("order",journal.contains(account) ? readRecord(account) : JSONObject.NULL);
            case "previewLimitOrder": return prepare(args,key,account);
            case "submitLimitOrder": return confirm(args,key,account);
            case "queryOrder": return query(args,key,account);
            default: throw new IllegalArgumentException("未知操作");
        }
    }

    private JSONObject positionFees(JSONObject args, JSONObject key) throws Exception {
        JSONArray requested = args.optJSONArray("types");
        if (requested == null || requested.length() == 0 || requested.length() > 3)
            throw new IllegalArgumentException("持仓类型参数无效");
        java.util.LinkedHashSet<String> types = new java.util.LinkedHashSet<>();
        for (int i = 0; i < requested.length(); i++) {
            String type = requested.optString(i, "");
            if (!type.equals("OPTION") && !type.equals("SWAP") && !type.equals("FUTURES"))
                throw new IllegalArgumentException("持仓类型参数无效");
            types.add(type);
        }
        JSONObject fees = new JSONObject();
        for (String type : types) {
            try {
                JSONArray data = get("/api/v5/account/trade-fee?instType=" + type, key).optJSONArray("data");
                JSONObject groups = new JSONObject();
                java.util.HashSet<String> ambiguousGroups = new java.util.HashSet<>();
                if (data != null) for (int i = 0; i < data.length(); i++) {
                    JSONArray feeGroups = data.optJSONObject(i) == null ? null : data.optJSONObject(i).optJSONArray("feeGroup");
                    if (feeGroups == null) continue;
                    for (int j = 0; j < feeGroups.length(); j++) {
                        JSONObject group = feeGroups.optJSONObject(j);
                        if (group == null) continue;
                        String groupId = group.optString("groupId", "");
                        double rate = group.optDouble("taker", Double.NaN);
                        if (groupId.isEmpty() || !Double.isFinite(rate) || ambiguousGroups.contains(groupId)) continue;
                        double cost = Math.max(0, -rate);
                        if (groups.has(groupId) && Math.abs(groups.optDouble(groupId) - cost) > 1e-12) {
                            groups.remove(groupId);
                            ambiguousGroups.add(groupId);
                            continue;
                        }
                        groups.put(groupId, cost);
                    }
                }
                fees.put(type, groups);
            } catch (Exception ignored) { }
        }
        return ok().put("fees", fees);
    }

    private JSONObject accountConfig(JSONObject key) throws Exception {
        return get("/api/v5/account/config",key).getJSONArray("data").getJSONObject(0);
    }

    private JSONObject prepare(JSONObject p, JSONObject key, String account) throws Exception {
        draft = null;
        String inst = p.getString("instId"), side = p.getString("side"), mode = p.getString("tdMode");
        if (!inst.matches("[A-Za-z0-9._-]{1,45}-USDT-SWAP") ||
                !("buy".equals(side) || "sell".equals(side)) || !("cross".equals(mode) || "isolated".equals(mode))) {
            throw new IllegalArgumentException("合约、方向或保证金模式无效");
        }
        if (!"limit".equals(p.optString("ordType","limit"))) throw new IllegalArgumentException("仅支持限价开仓");
        JSONObject cfg=accountConfig(key);
        String posMode = cfg.getString("posMode");
        if (!"net_mode".equals(posMode) && !"long_short_mode".equals(posMode)) throw new IllegalArgumentException("账户持仓模式无效");
        String pos = "net_mode".equals(posMode) ? "net" : "buy".equals(side) ? "long" : "short";
        if (!pos.equals(p.optString("posSide",pos))) throw new IllegalArgumentException("持仓模式已改变，请重新预览");
        JSONObject spec = get("/api/v5/public/instruments?instType=SWAP&instId="+encode(inst),null).getJSONArray("data").getJSONObject(0);
        if (!inst.equals(spec.getString("instId")) || !"live".equals(spec.getString("state")) ||
                !"USDT".equals(spec.getString("settleCcy")) || !"linear".equals(spec.getString("ctType")) ||
                !inst.substring(0,inst.length()-10).equalsIgnoreCase(spec.getString("ctValCcy"))) {
            throw new IllegalArgumentException("当前合约不满足 USDT 线性合约的风险计算条件");
        }
        BigDecimal px=number(p,"px"), sl=number(p,"slTriggerPx"), tp=number(p,"tpTriggerPx"), risk=number(p,"riskUsdt");
        BigDecimal tick=number(spec,"tickSz");
        for(BigDecimal price:new BigDecimal[]{px,sl,tp}) {
            if(price.remainder(tick).signum()!=0) throw new IllegalArgumentException("价格须为最小报价单位 "+tick+" 的整数倍");
        }
        if ("buy".equals(side) ? !(sl.compareTo(px)<0 && tp.compareTo(px)>0) : !(tp.compareTo(px)<0 && sl.compareTo(px)>0)) {
            throw new IllegalArgumentException("请核对多空方向与止损止盈价");
        }
        BigDecimal distance=px.subtract(sl).abs(), ct=number(spec,"ctVal");
        BigDecimal mult=spec.optString("ctMult").isEmpty()?BigDecimal.ONE:number(spec,"ctMult");
        BigDecimal sz=RrOrder.contracts(risk,distance,ct,mult,number(spec,"lotSz"),number(spec,"minSz"),number(spec,"maxLmtSz"));
        JSONObject result=ok().put("previewId",UUID.randomUUID().toString()).put("instId",inst)
            .put("side",side).put("tdMode",mode).put("posSide",pos).put("px",plain(px)).put("slTriggerPx",plain(sl))
            .put("tpTriggerPx",plain(tp)).put("sz",plain(sz)).put("riskUsdt",plain(sz.multiply(distance).multiply(ct).multiply(mult)));
        draft = result; draftAccount=account; draftName=credentials.activeName(); draftRevision=accountRevision; draftTime=SystemClock.elapsedRealtime();
        result.put("accountName",draftName).put("accountRevision",draftRevision);
        return result;
    }

    private JSONObject confirm(JSONObject args, JSONObject key, String account) throws Exception {
        if(draft==null || !account.equals(draftAccount) || !draft.getString("previewId").equals(args.optString("previewId")) ||
                draftRevision!=accountRevision || SystemClock.elapsedRealtime()-draftTime>120000) throw new IllegalArgumentException("预览已过期或账户已切换，请重新核对委托");
        JSONObject plan=draft; draft=null;
        JSONObject previous=readRecord(account);
        String prior=previous.optString("state");
        if("sending".equals(prior)||"unknown".equals(prior)) throw new IllegalStateException("上一笔提交结果待核实，请在账户页查单");
        String id="RR"+UUID.randomUUID().toString().replace("-","").substring(0,28);
        final long confirmRevision=draftRevision;
        JSONObject record=new JSONObject().put("instId",plan.getString("instId")).put("clOrdId",id)
            .put("state","confirming").put("message","等待本机确认");
        save(account,record);
        String message="账户  "+draftName+"\n\n"+plan.getString("instId")+"  ·  "+("buy".equals(plan.getString("side"))?"买入开多":"卖出开空")
            +"  ·  "+("cross".equals(plan.getString("tdMode"))?"全仓":"逐仓")
            +"\n\n限价    "+plan.getString("px")+"\n数量    "+plan.getString("sz")+" 张"
            +"\n止损    "+plan.getString("slTriggerPx")+"\n止盈    "+plan.getString("tpTriggerPx")
            +"\n价差风险    "+plan.getString("riskUsdt")+" USDT\n\n止盈止损使用 OKX 最新价触发。可在账户页查看入场委托状态。";
        activity.runOnUiThread(()->{
            if(activity.isFinishing()||activity.isDestroyed()){cancel(account,id);return;}
            AlertDialog dialog=new AlertDialog.Builder(activity).setTitle("提交 OKX 实盘限价单").setMessage(message)
                .setNegativeButton("取消",(d,w)->cancel(account,id))
                .setPositiveButton("提交实盘委托",(d,w)->worker.execute(()->send(plan,account,id,confirmRevision)))
                .setOnCancelListener(d->cancel(account,id)).create();
            dialog.show();
        });
        return ok().put("awaitingNativeConfirmation",true).put("clOrdId",id);
    }

    private void send(JSONObject plan,String account,String id,long confirmRevision) {
        boolean started=false;
        try {
            JSONObject current=credentials.read();
            if(confirmRevision!=accountRevision) throw new IllegalStateException("账户已切换，请重新预览");
            if(current==null||!account.equals(scope(current))) throw new IllegalStateException("API 账户已切换，请重新预览");
            JSONObject row=readRecord(account);
            if(!id.equals(row.optString("clOrdId"))||!"confirming".equals(row.optString("state")))return;
            // Commit before the first byte of a possible POST. Recovery uses this same ID for GET only.
            JSONObject payload=RrOrder.payload(plan,id);
            status(account,id,"sending","正在提交，请勿重复报单"); started=true;
            JSONObject response=request("POST","/api/v5/trade/order",payload,current);
            JSONObject ack=response.getJSONArray("data").getJSONObject(0);
            String sCode=ack.optString("sCode");
            if (!"0".equals(sCode)) {
                boolean uncertain="50004".equals(sCode)||"50026".equals(sCode)||"51603".equals(sCode);
                throw new Rejected(ack.optString("sMsg")+" ("+sCode+")",uncertain);
            }
            if(ack.optString("ordId").isEmpty()) throw new IllegalStateException("交易所尚未返回委托编号");
            status(account,id,"accepted","交易所已受理，委托号 "+ack.getString("ordId"));
        } catch(Rejected e) {recordError(account,id,e.uncertain?"unknown":"rejected",e);}
        catch(Exception e) {recordError(account,id,started?"unknown":"rejected",e);}
    }

    private JSONObject query(JSONObject args,JSONObject key,String account) throws Exception {
        JSONObject row=readRecord(account);
        String inst=row.getString("instId"), id=row.getString("clOrdId");
        if(!inst.equals(args.optString("instId"))||!id.equals(args.optString("clOrdId")))throw new IllegalArgumentException("当前委托已变更，请刷新账户");
        JSONObject res=get("/api/v5/trade/order?instId="+encode(inst)+"&clOrdId="+encode(id),key);
        JSONObject remote=res.getJSONArray("data").getJSONObject(0);
        if(!inst.equals(remote.getString("instId"))||!id.equals(remote.getString("clOrdId")))throw new IllegalArgumentException("交易所返回了其他委托");
        status(account,id,remote.getString("state"),"累计成交 "+remote.optString("accFillSz","0")+" 张");
        return res;
    }

    private void cancel(String account,String id) {
        try {status(account,id,"cancelled","已取消确认");}catch(Exception ignored){}
    }
    private void recordError(String account,String id,String state,Exception e) {
        try {status(account,id,state,e.getMessage());}catch(Exception ignored){}
    }
    private JSONObject readRecord(String account) throws Exception { return new JSONObject(journal.getString(account,"{}")); }
    private void save(String account,JSONObject row) {
        if(!journal.edit().putString(account,row.toString()).commit()) throw new IllegalStateException("保存本地委托记录失败");
    }
    private void status(String account,String id,String state,String message) throws Exception {
        JSONObject row=readRecord(account);
        if(!id.equals(row.optString("clOrdId")))return;
        save(account,row.put("state",state).put("message",message));
        activity.evaluateTradingCallback("window.onTradingStateChanged && window.onTradingStateChanged()");
    }

    private JSONObject get(String path,JSONObject key) throws Exception {return request("GET",path,null,key);}
    private JSONObject request(String method,String path,JSONObject body,JSONObject key) throws Exception {
        if(key!=null && (timeChecked==0 || SystemClock.elapsedRealtime()-timeChecked>180000)) {
            long before=System.currentTimeMillis();
            long server=get("/api/v5/public/time",null).getJSONArray("data").getJSONObject(0).getLong("ts");
            timeOffset=server-(before+(System.currentTimeMillis()-before)/2);
            timeChecked=SystemClock.elapsedRealtime();
        }
        String payload=body==null?"":body.toString();
        HttpsURLConnection c=(HttpsURLConnection)new URL(HOST+path).openConnection();
        c.setInstanceFollowRedirects(false);c.setConnectTimeout(10000);c.setReadTimeout(12000);
        c.setRequestMethod(method);c.setRequestProperty("Accept","application/json");
        try {
            if(key!=null){
                String ts=java.time.format.DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'",java.util.Locale.ROOT)
                    .withZone(java.time.ZoneOffset.UTC).format(Instant.ofEpochMilli(System.currentTimeMillis()+timeOffset));
                c.setRequestProperty("OK-ACCESS-KEY",key.getString("key"));
                c.setRequestProperty("OK-ACCESS-PASSPHRASE",key.getString("passphrase"));
                c.setRequestProperty("OK-ACCESS-TIMESTAMP",ts);
                c.setRequestProperty("OK-ACCESS-SIGN",RrOrder.signature(ts,method,path,payload,key.getString("secret")));
            }
            if(body!=null){byte[] bytes=payload.getBytes(StandardCharsets.UTF_8);c.setDoOutput(true);c.setFixedLengthStreamingMode(bytes.length);
                c.setRequestProperty("Content-Type","application/json");try(OutputStream out=c.getOutputStream()){out.write(bytes);}}
            int code=c.getResponseCode();
            if(code>=300 && code<400)throw new IllegalStateException("OKX 服务返回重定向");
            InputStream input=code>=400?c.getErrorStream():c.getInputStream();
            if(input==null)throw new IllegalStateException("OKX HTTP "+code);
            StringBuilder text=new StringBuilder();try(BufferedReader in=new BufferedReader(new InputStreamReader(input,StandardCharsets.UTF_8))){
                String line;while((line=in.readLine())!=null)text.append(line);}
            JSONObject res=new JSONObject(text.toString());
            if(code<200 || code>=300 || !"0".equals(res.optString("code"))) {
                JSONObject row=res.optJSONArray("data")!=null?res.optJSONArray("data").optJSONObject(0):null;
                String errCode=row!=null&&!row.optString("sCode").isEmpty()?row.optString("sCode"):res.optString("code");
                String desc=row!=null&&!row.optString("sMsg").isEmpty()?row.optString("sMsg"):res.optString("msg");
            // Duplicate client IDs and gateway timeouts require a status query, never a blind resend.
            throw new Rejected(desc+" ("+errCode+")",code>=500||"50004".equals(errCode)||"50026".equals(errCode)||"51603".equals(errCode));
            }
            return res;
        }finally{c.disconnect();}
    }

    @JavascriptInterface public void showCredentialDialog() {
        worker.execute(()->showProfiles());
    }
    private void showProfiles() {
        try {
            JSONArray profiles = credentials.profiles();
            String active = credentials.activeId();
            final String[] labels = new String[profiles.length() + 1];
            int selectedIndex = -1;
            for (int i = 0; i < profiles.length(); i++) {
                JSONObject profile = profiles.getJSONObject(i);
                String id = profile.getString("id");
                labels[i] = profile.getString("name") + (id.equals(active) ? "  ✓" : "");
                if (id.equals(active)) selectedIndex = i;
            }
            labels[profiles.length()] = "＋ 添加账户";
            final int initialSelection = selectedIndex;
            activity.runOnUiThread(() -> new AlertDialog.Builder(activity)
                .setTitle("OKX 账户（切换即生效）")
                .setSingleChoiceItems(labels, initialSelection, (dialog, index) -> {
                    dialog.dismiss();
                    if (index == profiles.length()) {
                        credentialForm(null, null);
                        return;
                    }
                    try {
                        String id = profiles.getJSONObject(index).getString("id");
                        if (id.equals(active)) return;
                        worker.execute(() -> {
                            try {
                                credentials.select(id);
                                accountRevision++;
                                draft = null;
                                credentialsChanged();
                                notice("已切换至 " + credentials.name(id));
                            } catch (Exception e) {
                                notice("账户切换失败，请重试");
                            }
                        });
                    } catch (Exception e) {
                        notice("账户信息无效，请重新打开账户列表");
                    }
                })
                .setNeutralButton("管理当前账户", (dialog, which) -> {
                    if (active == null) {
                        notice("请先添加账户");
                        return;
                    }
                    worker.execute(() -> {
                        try {
                            credentialForm(active, credentials.name(active));
                        } catch (Exception e) {
                            notice("读取当前账户失败，请重试");
                        }
                    });
                })
                .setNegativeButton("关闭", null)
                .show());
        } catch (Exception e) {
            notice("读取账户列表失败，请重试");
        }
    }

    private void credentialForm(String id, String oldName) {
        activity.runOnUiThread(() -> {
            LinearLayout box = new LinearLayout(activity);
            box.setOrientation(LinearLayout.VERTICAL);
            int padding = (int) (20 * activity.getResources().getDisplayMetrics().density);
            box.setPadding(padding, padding, padding, 0);

            EditText name = plainField(box, "账户名称");
            if (oldName != null) name.setText(oldName);
            EditText api = secretField(box, id == null ? "API Key" : "API Key（全部留空可只改名）");
            EditText secret = secretField(box, id == null ? "Secret Key" : "Secret Key（全部留空可只改名）");
            EditText pass = secretField(box, id == null ? "Passphrase" : "Passphrase（全部留空可只改名）");
            TextView hint = new TextView(activity);
            hint.setText("凭据使用 Android Keystore 加密保存在本机。");
            box.addView(hint);

            AlertDialog dialog = new AlertDialog.Builder(activity)
                .setTitle(id == null ? "添加 OKX 账户" : "编辑 OKX 账户")
                .setView(box).setNegativeButton("取消", null).setPositiveButton("保存", null).create();
            if (id != null) dialog.setButton(AlertDialog.BUTTON_NEUTRAL, "删除账户", (d, w) -> {});
            if (dialog.getWindow() != null) dialog.getWindow().addFlags(WindowManager.LayoutParams.FLAG_SECURE);
            dialog.show();

            if (id != null) {
                dialog.getButton(AlertDialog.BUTTON_NEUTRAL).setOnClickListener(view ->
                    new AlertDialog.Builder(activity).setTitle("删除账户？")
                        .setMessage("将删除此账户的本机凭据。删除当前账户后，需要手动选择其他账户。")
                        .setNegativeButton("取消", null)
                        .setPositiveButton("删除", (d, w) -> {
                            dialog.dismiss();
                            worker.execute(() -> {
                                try {
                                    credentials.remove(id);
                                    accountRevision++;
                                    draft = null;
                                    credentialsChanged();
                                    notice("账户已删除");
                                } catch (Exception e) {
                                    notice("删除账户失败，请重试");
                                }
                            });
                        }).show());
            }
            dialog.getButton(AlertDialog.BUTTON_POSITIVE).setOnClickListener(view -> {
                final String enteredName = name.getText().toString().trim();
                final String enteredKey = api.getText().toString().trim();
                final String enteredSecret = secret.getText().toString().trim();
                final String enteredPass = pass.getText().toString();
                if (enteredName.isEmpty() || enteredName.length() > 40) {
                    hint.setText("账户名称须为 1 到 40 个字符");
                    return;
                }
                boolean allEmpty = enteredKey.isEmpty() && enteredSecret.isEmpty() && enteredPass.isEmpty();
                boolean allFilled = !enteredKey.isEmpty() && !enteredSecret.isEmpty() && !enteredPass.isEmpty();
                if (id == null && !allFilled || id != null && !allEmpty && !allFilled) {
                    hint.setText(id == null ? "请填写全部三项凭据" : "编辑时凭据须全部留空或全部填写");
                    return;
                }
                dialog.dismiss();
                worker.execute(() -> {
                    try {
                        String key = enteredKey;
                        String secretValue = enteredSecret;
                        String passValue = enteredPass;
                        if (allEmpty) {
                            JSONObject existing = credentials.read(id);
                            key = existing.getString("key");
                            secretValue = existing.getString("secret");
                            passValue = existing.getString("passphrase");
                        }
                        credentials.save(enteredName, key, secretValue, passValue, id);
                        accountRevision++;
                        draft = null;
                        credentialsChanged();
                        notice("账户已保存：" + enteredName);
                    } catch (Exception e) {
                        notice("账户保存失败，请检查账户名称是否重复及凭据是否有效");
                    }
                });
            });
        });
    }
    private EditText plainField(LinearLayout box,String hint){EditText f=new EditText(activity);f.setSingleLine(true);f.setHint(hint);box.addView(f);return f;}
    private EditText secretField(LinearLayout box,String hint) {
        EditText f=new EditText(activity); f.setSingleLine(true);f.setHint(hint);
        f.setInputType(InputType.TYPE_CLASS_TEXT|InputType.TYPE_TEXT_VARIATION_PASSWORD);
        f.setImportantForAutofill(android.view.View.IMPORTANT_FOR_AUTOFILL_NO);box.addView(f);return f;
    }
    private void notice(String text) {activity.runOnUiThread(()->Toast.makeText(activity,text,Toast.LENGTH_LONG).show());}
    private void credentialsChanged() {
        activity.evaluateTradingCallback("window.onTradingCredentialsChanged && window.onTradingCredentialsChanged()");
    }
    private static String scope(JSONObject key) throws Exception {
        byte[] digest=MessageDigest.getInstance("SHA-256").digest(key.getString("key").getBytes(StandardCharsets.UTF_8));
        return java.util.Base64.getEncoder().encodeToString(digest);
    }
    private static BigDecimal number(JSONObject obj,String field) throws Exception {
        BigDecimal v=new BigDecimal(obj.getString(field));
        if(v.signum()<=0)throw new IllegalArgumentException("字段 "+field+" 必须大于零");
        return v;
    }
    private static String plain(BigDecimal d){return d.stripTrailingZeros().toPlainString();}
    private static String encode(String s) throws Exception{return URLEncoder.encode(s,"UTF-8");}
    private static JSONObject ok() throws Exception{return new JSONObject().put("ok",true);}
    private static JSONObject error(Exception e){JSONObject o=new JSONObject();try{o.put("ok",false).put("error",e.getMessage());}catch(Exception ignored){}return o;}
    private static final class Rejected extends Exception{
        final boolean uncertain;
        Rejected(String message){this(message,false);}
        Rejected(String message,boolean uncertain){super(message);this.uncertain=uncertain;}
    }
}
