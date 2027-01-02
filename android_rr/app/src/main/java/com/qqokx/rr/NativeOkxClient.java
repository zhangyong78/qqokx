package com.qqokx.rr;

import android.app.AlertDialog;
import android.content.SharedPreferences;
import android.os.SystemClock;
import android.os.Handler;
import android.os.Looper;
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
    private JSONObject plainDraft;
    private String plainDraftAccount;
    private long plainDraftRevision, plainDraftTime;
    private long plainDraftForegroundRevision;
    private String plainConfirmingId="";
    private JSONObject actionDraft;
    private String actionAccount;
    private long actionRevision, actionTime, actionForegroundRevision;
    private JSONObject protectionDraft;
    private JSONObject triggerCancelDraft;
    private volatile boolean foreground = true;
    private volatile long foregroundRevision;
    private final Handler mainHandler=new Handler(Looper.getMainLooper());
    private JSONObject followState;
    private volatile String followMessage="";
    private String followAccount;
    private long followRevision,followForegroundRevision;
    private volatile boolean followActive;
    private volatile long followGeneration;
    private volatile Runnable followTimer;

    NativeOkxClient(MainActivity activity) {
        this.activity = activity;
        credentials = new SecureCredentialStore(activity);
        journal = activity.getSharedPreferences("rr_live_journal_v2", 0);
    }

    void close() {
        // Graceful shutdown drains accepted work; never interrupt an order POST already in flight.
        setForeground(false);
        worker.shutdown();
    }

    // Wired by MainActivity lifecycle. Order management remains available only while foregrounded.
    synchronized void setForeground(boolean visible) {
        if(foreground!=visible)foregroundRevision++;
        foreground=visible;
        if(!visible)stopFollow("应用离开前台");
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
        if ("previewLimitOrder".equals(method) || "submitLimitOrder".equals(method)
                || "previewPlainLimitOrder".equals(method) || "submitPlainLimitOrder".equals(method) || "getPositionFees".equals(method)
                || method.startsWith("previewOrder") || "confirmOrderAction".equals(method)
                || "previewProtectionAction".equals(method) || "confirmProtectionAction".equals(method)
                || "previewTriggerCancel".equals(method) || "submitTriggerCancel".equals(method)
                || "getInstrumentOrders".equals(method) || "getInstrumentPositions".equals(method) || "getPlainOrderStatus".equals(method) || "getTriggerOrderStatus".equals(method)
                || "getSpotBookAssets".equals(method)
                || "getAlgoOrders".equals(method) || "getTodayOrders".equals(method)
                || method.startsWith("getHistory") || "getPositionHistory".equals(method)) {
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
                String type=plainInstrumentType(args.optString("instType","SWAP")),inst=args.getString("instId");validatePlainInstrument(type,inst);
                if("SPOT".equals(type))return ok().put("data",new JSONArray());
                return get("/api/v5/account/positions?instType="+type+"&instId="+encode(inst),key);
            }
            case "getAccountBalance": return get("/api/v5/account/balance",key);
            case "getSpotBookAssets": {
                String inst=args.getString("instId");
                validatePlainInstrument("SPOT",inst);
                return get("/api/v5/account/balance?ccy="+encode(inst.replace('-',',')),key);
            }
            case "getPositionFees": return positionFees(args, key);
            case "getRecentOrders": return get("/api/v5/trade/orders-pending?instType=SWAP",key);
            case "getInstrumentOrders": {String type=plainInstrumentType(args.optString("instType","SWAP")),inst=args.getString("instId");validatePlainInstrument(type,inst);return get("/api/v5/trade/orders-pending?instType="+type+"&instId="+encode(inst),key);}
            case "getAlgoOrders": {
                String inst=args.optString("instId", "");
                String filter=inst.isEmpty()?"":"&instId="+encode(swapInst(inst));
                JSONArray rows=new JSONArray();
                for(String type:new String[]{"conditional,oco","trigger"}) {
                    String after="";
                    for(int page=0;page<20;page++) {
                        JSONArray data=get("/api/v5/trade/orders-algo-pending?ordType="+encode(type)+"&instType=SWAP"+filter+"&limit=100"+(after.isEmpty()?"":"&after="+encode(after)),key).getJSONArray("data");
                        for(int i=0;i<data.length();i++)rows.put(data.getJSONObject(i));
                        if(data.length()<100)break;
                        String next=data.getJSONObject(data.length()-1).optString("algoId");
                        if(next.isEmpty()||next.equals(after))throw new IllegalStateException("算法委托分页失败");
                        after=next;
                        if(page==19)throw new IllegalStateException("算法委托数量过多，请在 OKX 查看完整列表");
                    }
                }
                return ok().put("data",rows);
            }
            case "getTodayOrders": return todayOrders(args,key);
            case "getHistoryOrders": return historyOrders(args,key);
            case "getHistoryFills": return historyFills(args,key);
            case "getPositionHistory": return positionHistory(args,key);
            case "getLastOrder": return ok().put("order",journal.contains(account) ? readRecord(account) : JSONObject.NULL);
            case "getPlainOrderStatus": return plainOrderStatus(args,key,account);
            case "getTriggerOrderStatus": return triggerOrderStatus(args,key,account);
            case "previewLimitOrder": return prepare(args,key,account);
            case "submitLimitOrder": return confirm(args,key,account);
            case "previewPlainLimitOrder": return preparePlainLimitOrder(args,key,account);
            case "submitPlainLimitOrder": return confirmPlainLimitOrder(args,key,account);
            case "queryOrder": return query(args,key,account);
            case "previewOrderAction": return previewOrderAction(args,key,account);
            case "confirmOrderAction": return confirmOrderAction(args,key,account);
            case "previewProtectionAction": return previewProtectionAction(args,key,account);
            case "confirmProtectionAction": return confirmProtectionAction(args,key,account);
            case "previewTriggerCancel": return previewTriggerCancel(args,key,account);
            case "submitTriggerCancel": return confirmTriggerCancel(args,key,account);
            case "getOrderFollow": return orderFollowStatus(args,account);
            case "stopOrderFollow": return stopOrderFollow(args);
            default: throw new IllegalArgumentException("未知操作");
        }
    }

    private JSONObject positionFees(JSONObject args, JSONObject key) throws Exception {
        JSONObject requested = args.optJSONObject("families");
        if (requested == null || requested.length() == 0 || requested.length() > 3)
            throw new IllegalArgumentException("持仓类型参数无效");
        JSONObject fees = new JSONObject();
        for (String type : new String[]{"OPTION", "SWAP", "FUTURES"}) {
            JSONArray families = requested.optJSONArray(type);
            if (families == null) continue;
            if (!type.equals("OPTION") && !type.equals("SWAP") && !type.equals("FUTURES"))
                throw new IllegalArgumentException("持仓类型参数无效");
            JSONObject typeFees = new JSONObject();
            for (int i = 0; i < families.length(); i++) {
                String family = families.optString(i, "");
                if (family.isEmpty() || family.length() > 32 || !family.matches("[A-Z0-9]+-[A-Z0-9]+")) continue;
                try {
                    JSONArray data = get("/api/v5/account/trade-fee?instType=" + type + "&instFamily=" + family, key).optJSONArray("data");
                    JSONObject groups = new JSONObject();
                    java.util.HashSet<String> ambiguous = new java.util.HashSet<>();
                    boolean hasAmbiguousGroup = false;
                    if (data != null) for (int j = 0; j < data.length(); j++) {
                        JSONArray feeGroups = data.optJSONObject(j) == null ? null : data.optJSONObject(j).optJSONArray("feeGroup");
                        if (feeGroups == null) continue;
                        for (int k = 0; k < feeGroups.length(); k++) {
                            JSONObject group = feeGroups.optJSONObject(k); if (group == null) continue;
                            String groupId = group.optString("groupId", ""); double rate = group.optDouble("taker", Double.NaN);
                            if (groupId.isEmpty() || !Double.isFinite(rate) || ambiguous.contains(groupId)) continue;
                            double cost = Math.max(0, -rate);
                            if (groups.has(groupId) && Math.abs(groups.optDouble(groupId) - cost) > 1e-12) { groups.remove(groupId); ambiguous.add(groupId); hasAmbiguousGroup = true; }
                            else groups.put(groupId, cost);
                        }
                    }
                    JSONObject familyFee = new JSONObject().put("groups", groups);
                    if (!hasAmbiguousGroup && groups.length() == 1) familyFee.put("unique", true).put("uniqueCost", groups.optDouble(groups.keys().next()));
                    typeFees.put(family, familyFee);
                } catch (Exception ignored) { }
            }
            fees.put(type, typeFees);
        }
        return ok().put("fees", fees);
    }

    private JSONObject todayOrders(JSONObject args, JSONObject key) throws Exception {
        long begin=args.getLong("begin"), now=System.currentTimeMillis();
        if(begin<now-26L*60*60*1000 || begin>now)
            throw new IllegalArgumentException("本地日开始时间无效");
        JSONObject open=get("/api/v5/trade/orders-pending?instType=SWAP",key);
        JSONArray rows=new JSONArray(); java.util.HashSet<String> ids=new java.util.HashSet<>();
        JSONArray od=open.optJSONArray("data");
        if(od!=null) for(int i=0;i<od.length();i++){JSONObject x=od.optJSONObject(i);if(x!=null){rows.put(x);ids.add(x.optString("instId")+"/"+x.optString("ordId"));}}
        boolean partial=od!=null&&od.length()>=100;
        try {
            JSONObject hist=get("/api/v5/trade/orders-history?instType=SWAP&begin="+begin,key);
            JSONArray hd=hist.optJSONArray("data");
            if (hd!=null&&hd.length()>=100) partial=true;
            if(hd!=null) for(int i=0;i<hd.length();i++){JSONObject x=hd.optJSONObject(i);if(x==null)continue;
                long ct;try{ct=Long.parseLong(x.optString("cTime","0"));}catch(Exception e){continue;}
                String id=x.optString("instId")+"/"+x.optString("ordId");
                if(ct>=begin && ids.add(id))rows.put(x);
            }
        } catch(Exception e){partial=true;}
        return ok().put("data",rows).put("partial",partial);
    }

    private JSONObject historyOrders(JSONObject args, JSONObject key) throws Exception {
        requireCurrentHistoryRevision(args);
        String instType=historyInstType(args.optString("instType","SWAP"),true);
        String range=args.optString("range","3m");
        if(!"3m".equals(range)&&!"7d".equals(range))throw new IllegalArgumentException("委托历史范围无效");
        String after=historyCursor(args.optString("after",""),32);
        int limit=historyLimit(args.optInt("limit",30));
        String path="/api/v5/trade/"+("7d".equals(range)?"orders-history":"orders-history-archive")+
            "?instType="+instType+"&limit="+limit+(after.isEmpty()?"":"&after="+encode(after));
        JSONArray raw=get(path,key).optJSONArray("data"),rows=new JSONArray();
        if(raw==null)raw=new JSONArray();
        String next="";
        for(int i=0;i<raw.length();i++){
            JSONObject row=raw.optJSONObject(i);if(row==null)continue;
            next=row.optString("ordId",next);
            rows.put(row);
        }
        requireCurrentHistoryRevision(args);
        return historyPage(rows,raw.length(),limit,next);
    }

    private JSONObject historyFills(JSONObject args, JSONObject key) throws Exception {
        requireCurrentHistoryRevision(args);
        String instType=historyInstType(args.optString("instType","SWAP"),true);
        String after=historyCursor(args.optString("after",""),32);
        int limit=historyLimit(args.optInt("limit",30));
        String instId=args.optString("instId","");
        if(!instId.isEmpty()&&(!"OPTION".equals(instType)||!instId.matches("[A-Z0-9]+-[A-Z0-9]+-[0-9]{6}-[0-9]+(?:\\.[0-9]+)?-[CP]")))
            throw new IllegalArgumentException("期权合约无效");
        String path="/api/v5/trade/fills-history?instType="+instType+"&limit="+limit+(instId.isEmpty()?"":"&instId="+encode(instId))+(after.isEmpty()?"":"&after="+encode(after));
        JSONArray rows=get(path,key).optJSONArray("data");if(rows==null)rows=new JSONArray();
        requireCurrentHistoryRevision(args);
        String next=rows.length()==0?"":rows.optJSONObject(rows.length()-1).optString("billId","");
        return historyPage(rows,rows.length(),limit,next);
    }

    private JSONObject positionHistory(JSONObject args, JSONObject key) throws Exception {
        requireCurrentHistoryRevision(args);
        String instType=historyInstType(args.optString("instType","SWAP"),false);
        String after=historyCursor(args.optString("after",""),20);
        int limit=historyLimit(args.optInt("limit",30));
        String path="/api/v5/account/positions-history?instType="+instType+"&limit="+limit+(after.isEmpty()?"":"&after="+encode(after));
        JSONArray rows=get(path,key).optJSONArray("data");if(rows==null)rows=new JSONArray();
        requireCurrentHistoryRevision(args);
        // OKX may return more than limit when a timestamp is shared. Keep the entire response
        // together and advance only by uTime; never use posId as a cursor.
        String next=rows.length()==0?"":rows.optJSONObject(rows.length()-1).optString("uTime","");
        return historyPage(rows,rows.length(),limit,next);
    }

    private static JSONObject historyPage(JSONArray rows,int rawCount,int limit,String next) throws Exception {
        boolean more=rawCount>=limit&&!next.isEmpty();
        return ok().put("items",rows).put("nextCursor",more?next:JSONObject.NULL).put("hasMore",more);
    }
    private void requireCurrentHistoryRevision(JSONObject args) throws Exception {
        if(args.optLong("accountRevision",-1)!=accountRevision)throw new IllegalStateException("账户状态已变化，历史请求已丢弃");
    }
    private static int historyLimit(int limit){if(limit<1||limit>100)throw new IllegalArgumentException("历史记录分页大小无效");return limit;}
    private static String historyCursor(String value,int max){if(value==null||value.isEmpty())return "";if(value.length()>max||!value.matches("[0-9]+"))throw new IllegalArgumentException("历史记录游标无效");return value;}
    private static String historyInstType(String value,boolean allowSpot){
        if("SWAP".equals(value)||"FUTURES".equals(value)||"OPTION".equals(value)||"MARGIN".equals(value)||(allowSpot&&"SPOT".equals(value)))return value;
        throw new IllegalArgumentException("历史记录产品类型无效");
    }

    private JSONObject previewOrderAction(JSONObject args,JSONObject key,String account) throws Exception {
        actionDraft=null;
        if(!foreground)throw new IllegalStateException("请在前台核对委托操作");
        long previewForeground=foregroundRevision;
        String action=args.getString("action"), type=plainInstrumentType(args.optString("instType","SWAP")), inst=args.getString("instId"), ordId=args.getString("ordId");
        validatePlainInstrument(type,inst);
        if("chase".equals(action))swapInst(inst);
        if(followActive&&followState!=null&&inst.equals(followState.optString("instId"))&&ordId.equals(followState.optString("ordId")))throw new IllegalStateException("该委托正在跟随，请先停止");
        if(!"amend".equals(action)&&!"cancel".equals(action)&&!"chase".equals(action))throw new IllegalArgumentException("操作类型无效");
        if(ordId.isEmpty()||ordId.length()>32)throw new IllegalArgumentException("委托编号无效");
        JSONObject order=exactOrder(inst,ordId,key);
        if(!type.equals(order.optString("instType",type)))throw new IllegalStateException("委托产品类型已变化");
        if("chase".equals(action))requireUnfilled(order);else requireCancelable(order);
        JSONObject plan=ok().put("actionId",UUID.randomUUID().toString()).put("action",action).put("instType",type).put("instId",inst).put("ordId",ordId)
            .put("accountName",credentials.activeName()).put("accountRevision",accountRevision)
            .put("oldPx",order.optString("px")).put("oldSz",order.optString("sz"))
            .put("accFillSz",order.optString("accFillSz","0")).put("state",order.optString("state")).put("side",order.optString("side"))
            .put("attachments",attachmentSignature(order));
        if("amend".equals(action)){
            if("OPTION".equals(type)&&("pxVol".equals(order.optString("pxType"))||"pxUsd".equals(order.optString("pxType"))))
                throw new IllegalArgumentException("请在 OKX 修改以美元或波动率报价的期权单");
            JSONObject spec=livePlainSpec(type,inst);
            BigDecimal px=number(args,"price"), tick=plainPriceTick(spec,type,inst,px);
            if(px.signum()<=0||px.remainder(tick).signum()!=0)throw new IllegalArgumentException("价格须符合最小报价单位 "+tick);
            BigDecimal old=new BigDecimal(order.getString("px"));
            String side=order.getString("side");
            JSONArray exits=order.optJSONArray("attachAlgoOrds");
            if((exits!=null&&exits.length()>0)||!order.optString("slTriggerPx","").isEmpty()||!order.optString("tpTriggerPx","").isEmpty()){
                if(!"SWAP".equals(type))throw new IllegalArgumentException("请在原委托入口管理附有保护的订单");
                requireUnfilled(order);
            }
            if(exits!=null&&exits.length()>1)throw new IllegalArgumentException("无法验证多个附带保护单");
            JSONObject exit=exits==null||exits.length()==0?null:exits.optJSONObject(0);
            BigDecimal stop=exit==null?null:new BigDecimal(exit.optString("slTriggerPx","0"));
            BigDecimal target=exit==null?null:new BigDecimal(exit.optString("tpTriggerPx","0"));
            if(exit!=null&&(stop==null||stop.signum()<=0||target==null||target.signum()<=0))throw new IllegalArgumentException("附带保护单信息不完整");
            BigDecimal newSize=new BigDecimal(order.getString("sz"));
            if(stop!=null){
                if("buy".equals(side)?!(stop.compareTo(px)<0&&target.compareTo(px)>0):!(target.compareTo(px)<0&&stop.compareTo(px)>0))throw new IllegalArgumentException("新价格与原止盈止损价关系无效");
                BigDecimal oldDistance=old.subtract(stop).abs(), newDistance=px.subtract(stop).abs();
                if(newDistance.compareTo(oldDistance)>0){
                    BigDecimal lot=number(spec,"lotSz"), min=number(spec,"minSz");
                    newSize=RrOrder.sizeAtOrBelowStopRisk(newSize,oldDistance,newDistance,lot,min);
                }
                plan.put("stopPx",plain(stop)).put("targetPx",plain(target));
            }
            plan.put("newPx",plain(px));
            if(stop!=null)plan.put("newSz",plain(newSize));
        } else if("chase".equals(action)) {
            if(followActive)throw new IllegalStateException("已有跟随委托任务，请先停止");
            JSONObject exit=singleRrExit(order);
            if(exit==null)throw new IllegalArgumentException("仅支持可核验的单组固定止盈止损委托");
            JSONObject spec=get("/api/v5/public/instruments?instType=SWAP&instId="+encode(inst),null).getJSONArray("data").getJSONObject(0);
            plan.put("stopPx",exit.getString("slTriggerPx")).put("targetPx",exit.getString("tpTriggerPx"));
            plan.put("tickSz",spec.getString("tickSz")).put("lotSz",spec.getString("lotSz")).put("minSz",spec.getString("minSz"));
            JSONObject book=get("/api/v5/market/books?instId="+encode(inst)+"&sz=1",null).getJSONArray("data").getJSONObject(0);
            long ts=Long.parseLong(book.getString("ts"));
            if(Math.abs(System.currentTimeMillis()-ts)>5000)throw new IllegalStateException("盘口数据已过期");
            BigDecimal quote=bestQuote(book,order.getString("side"));
            BigDecimal stop=number(exit,"slTriggerPx"), target=number(exit,"tpTriggerPx");
            String side=order.getString("side");
            if (!betweenExits(side,quote,stop,target)) throw new IllegalStateException("盘口价格已越过原止盈止损范围");
            if (quote.remainder(number(spec,"tickSz")).signum()!=0) throw new IllegalStateException("盘口价格不符合报价精度");
            BigDecimal newSize=RrOrder.sizeAtOrBelowStopRisk(number(order,"sz"),number(order,"px").subtract(stop).abs(),
                quote.subtract(stop).abs(),number(spec,"lotSz"),number(spec,"minSz"));
            plan.put("newPx",plain(quote)).put("newSz",plain(newSize));
        }
        if(!foreground||previewForeground!=foregroundRevision)throw new IllegalStateException("应用状态已变化，请重新预览");
        actionDraft=plan;actionAccount=account;actionRevision=accountRevision;actionTime=SystemClock.elapsedRealtime();actionForegroundRevision=previewForeground;
        return plan;
    }

    private JSONObject confirmOrderAction(JSONObject args,JSONObject key,String account)throws Exception{
        JSONObject p=actionDraft; actionDraft=null;
        if(p==null||!foreground||actionForegroundRevision!=foregroundRevision||!account.equals(actionAccount)||!p.optString("actionId").equals(args.optString("actionId"))||actionRevision!=accountRevision||SystemClock.elapsedRealtime()-actionTime>60000)
            throw new IllegalStateException("订单操作预览已过期或账户已切换");
        checkActionSnapshot(p,exactOrder(p.getString("instId"),p.getString("ordId"),key));
        String inst=p.getString("instId"),ord=p.getString("ordId"),action=p.getString("action");
        if("chase".equals(action)){
            JSONObject current=exactOrder(inst,ord,key);requireUnfilled(current);
            if(!p.optString("attachments").equals(attachmentSignature(current))||!sameDecimal(p.optString("oldPx"),current.optString("px"))||!sameDecimal(p.optString("oldSz"),current.optString("sz")))throw new IllegalStateException("委托或止盈止损已变化，请重新预览");
            startFollowConfirmation(p,account,actionRevision,actionForegroundRevision);
            return ok().put("awaitingNativeConfirmation",true).put("actionId",p.getString("actionId"));
        }
        JSONObject payload=new JSONObject().put("instId",inst).put("ordId",ord);
        String path;
        if("amend".equals(action)){
            payload.put("newPx",p.getString("newPx")).put("cxlOnFail",false).put("reqId",UUID.randomUUID().toString().replace("-",""));
            if(p.has("newSz"))payload.put("newSz",p.getString("newSz"));
            path="/api/v5/trade/amend-order";
        }
        else path="/api/v5/trade/cancel-order";
        showActionConfirmation(p,account,actionRevision,actionForegroundRevision,payload,path);
        return ok().put("awaitingNativeConfirmation",true).put("actionId",p.getString("actionId"));
    }

    private JSONObject previewProtectionAction(JSONObject args,JSONObject key,String account)throws Exception{
        protectionDraft=null;
        if(!foreground)throw new IllegalStateException("请在前台核对止盈止损修改");
        long fg=foregroundRevision;
        String inst=swapInst(args.getString("instId")),algoId=args.getString("algoId"),field=args.getString("field");
        if(algoId.isEmpty()||algoId.length()>32||!("slTriggerPx".equals(field)||"tpTriggerPx".equals(field)))throw new IllegalArgumentException("止盈止损委托参数无效");
        JSONObject algo=exactAlgo(inst,algoId,key);requireLiveProtection(algo);
        String type=algo.optString(field+"Type","last");
        BigDecimal quote=protectionQuote(inst,type);
        JSONObject spec=get("/api/v5/public/instruments?instType=SWAP&instId="+encode(inst),null).getJSONArray("data").getJSONObject(0);
        BigDecimal tick=number(spec,"tickSz"), entry=null, stop=decimalOrNull(algo.optString("slTriggerPx")), target=decimalOrNull(algo.optString("tpTriggerPx"));
        String posSide=resolveProtectionSide(inst,algo,key);
        JSONObject position=protectionPosition(inst,posSide,key);
        entry=number(position,"avgPx");
        String mode=args.optString("mode","manual");
        BigDecimal fee="manual".equals(mode)?BigDecimal.ZERO:protectionTakerFee(inst,key);
        BigDecimal originalStop=stop;
        BigDecimal next;
        if("manual".equals(mode)) next=number(args,"price");
        else {
            BigDecimal multiple;
            switch(mode){case "breakeven": multiple=BigDecimal.ZERO;break;case "r1":multiple=BigDecimal.ONE;break;case "r2":multiple=BigDecimal.valueOf(2);break;case "rn":multiple=number(args,"multiple");if(multiple.compareTo(BigDecimal.valueOf(0.1))<0||multiple.compareTo(BigDecimal.valueOf(20))>0)throw new IllegalArgumentException("N R 请设置在 0.1 到 20 之间");break;default:throw new IllegalArgumentException("快捷价格类型无效");}
            if(stop==null||stop.signum()<=0)throw new IllegalStateException("当前委托没有止损价，无法按 R 计算；请先设置止损");
            BigDecimal risk=entry.subtract(stop).abs();
            if("long".equals(posSide)) next=entry.multiply(BigDecimal.ONE.add(fee)).add(risk.multiply(multiple)).divide(BigDecimal.ONE.subtract(fee),18,java.math.RoundingMode.HALF_UP);
            else next=entry.multiply(BigDecimal.ONE.subtract(fee)).subtract(risk.multiply(multiple)).divide(BigDecimal.ONE.add(fee),18,java.math.RoundingMode.HALF_UP);
            next=next.divide(tick,0,"long".equals(posSide)?java.math.RoundingMode.CEILING:java.math.RoundingMode.FLOOR).multiply(tick);
            field="slTriggerPx";
            if(originalStop!=null&&("long".equals(posSide)?next.compareTo(originalStop)<0:next.compareTo(originalStop)>0))throw new IllegalArgumentException("快捷止损价会放宽现有保护，请选择更有利的 R 档位或手动输入更安全的价格");
        }
        if(next.signum()<=0||next.remainder(tick).signum()!=0)throw new IllegalArgumentException("新价格必须大于 0，且符合最小报价单位 "+plain(tick));
        if("slTriggerPx".equals(field))stop=next;else target=next;
        String slType=algo.optString("slTriggerPxType","last"),tpType=algo.optString("tpTriggerPxType","last");
        BigDecimal slQuote=stop==null?null:("slTriggerPx".equals(field)?quote:protectionQuote(inst,slType));
        BigDecimal tpQuote=target==null?null:("tpTriggerPx".equals(field)?quote:protectionQuote(inst,tpType));
        validateProtectionPrices(posSide,slQuote,tpQuote,stop,target);
        JSONObject plan=ok().put("actionId",UUID.randomUUID().toString()).put("instId",inst).put("algoId",algoId).put("field",field)
            .put("oldPx",algo.optString(field)).put("newPx",plain(next)).put("lastPx",plain(quote)).put("triggerType",type)
            .put("posSide",posSide).put("entryPx",plain(entry)).put("feeRate","manual".equals(mode)?"":plain(fee)).put("state",algo.optString("state"))
            .put("oldTpPx",algo.optString("tpTriggerPx","0")).put("oldSlPx",algo.optString("slTriggerPx","0"))
            .put("oldTpType",algo.optString("tpTriggerPxType","last")).put("oldSlType",algo.optString("slTriggerPxType","last"))
            .put("tpPx",target==null?"":plain(target)).put("slPx",stop==null?"":plain(stop)).put("accountName",credentials.activeName());
        if(!foreground||fg!=foregroundRevision)throw new IllegalStateException("应用状态已变化，请重新预览");
        protectionDraft=plan;actionAccount=account;actionRevision=accountRevision;actionTime=SystemClock.elapsedRealtime();actionForegroundRevision=fg;
        return plan;
    }

    private JSONObject confirmProtectionAction(JSONObject args,JSONObject key,String account)throws Exception{
        JSONObject p=protectionDraft;protectionDraft=null;
        if(p==null||!foreground||actionForegroundRevision!=foregroundRevision||!account.equals(actionAccount)||!p.optString("actionId").equals(args.optString("actionId"))||actionRevision!=accountRevision||SystemClock.elapsedRealtime()-actionTime>60000)
            throw new IllegalStateException("止盈止损预览已过期或账户已切换");
        String inst=p.getString("instId"),algoId=p.getString("algoId"),field=p.getString("field");
        JSONObject current=exactAlgo(inst,algoId,key);requireLiveProtection(current);
        if(!sameOptionalDecimal(p.optString("oldPx"),current.optString(field))||!sameOptionalDecimal(p.optString("oldTpPx"),current.optString("tpTriggerPx","0"))||!sameOptionalDecimal(p.optString("oldSlPx"),current.optString("slTriggerPx","0"))||!p.optString("oldTpType").equals(current.optString("tpTriggerPxType","last"))||!p.optString("oldSlType").equals(current.optString("slTriggerPxType","last"))||!p.optString("state").equals(current.optString("state")))throw new IllegalStateException("止盈止损委托已变化，请重新预览");
        BigDecimal sl=decimalOrNull(p.optString("slPx")),tp=decimalOrNull(p.optString("tpPx"));
        BigDecimal slQuote=sl==null?null:protectionQuote(inst,current.optString("slTriggerPxType","last"));
        BigDecimal tpQuote=tp==null?null:protectionQuote(inst,current.optString("tpTriggerPxType","last"));
        JSONObject position=protectionPosition(inst,p.getString("posSide"),key);
        if(!sameDecimal(p.getString("entryPx"),position.optString("avgPx")))throw new IllegalStateException("持仓均价已变化，请重新预览");
        validateProtectionPrices(p.getString("posSide"),slQuote,tpQuote,sl,tp);
        showProtectionConfirmation(p,account,actionRevision,actionForegroundRevision);
        return ok().put("awaitingNativeConfirmation",true).put("actionId",p.getString("actionId"));
    }

    private JSONObject previewTriggerCancel(JSONObject args,JSONObject key,String account)throws Exception{
        triggerCancelDraft=null;
        String inst=swapInst(args.getString("instId")),algoId=args.getString("algoId");
        if(algoId.isEmpty()||algoId.length()>32)throw new IllegalArgumentException("触发委托编号无效");
        JSONObject algo=exactAlgo(inst,algoId,key);
        if(!"trigger".equals(algo.optString("ordType"))||!"live".equals(algo.optString("state")))throw new IllegalStateException("仅支持撤销活动中的触发委托");
        JSONObject p=ok().put("previewId",UUID.randomUUID().toString()).put("instId",inst).put("algoId",algoId)
            .put("side",algo.optString("side")).put("triggerPx",algo.optString("triggerPx"))
            .put("orderPx",algo.optString("orderPx")).put("sz",algo.optString("sz"))
            .put("state",algo.optString("state")).put("accountName",credentials.activeName());
        triggerCancelDraft=p;actionAccount=account;actionRevision=accountRevision;actionTime=SystemClock.elapsedRealtime();
        actionForegroundRevision=foregroundRevision;
        return p;
    }

    private JSONObject confirmTriggerCancel(JSONObject args,JSONObject key,String account)throws Exception{
        JSONObject p=triggerCancelDraft;triggerCancelDraft=null;
        if(p==null||!foreground||actionForegroundRevision!=foregroundRevision||!account.equals(actionAccount)||
                !p.optString("previewId").equals(args.optString("previewId"))||actionRevision!=accountRevision||
                SystemClock.elapsedRealtime()-actionTime>60000)throw new IllegalStateException("触发委托撤销预览已过期或账户已切换");
        JSONObject current=exactAlgo(p.getString("instId"),p.getString("algoId"),key);
        if(!"trigger".equals(current.optString("ordType"))||!p.optString("state").equals(current.optString("state"))||!"live".equals(current.optString("state")))
            throw new IllegalStateException("触发委托状态已变化，请刷新后重试");
        activity.runOnUiThread(()->{if(activity.isFinishing()||activity.isDestroyed()||!foreground||actionForegroundRevision!=foregroundRevision||actionRevision!=accountRevision)return;
            new AlertDialog.Builder(activity).setTitle("确认撤销触发委托")
                .setMessage("账户  "+p.optString("accountName")+"\n\n"+p.optString("instId")+" · "+p.optString("algoId")+
                    "\n方向  "+p.optString("side")+"\n触发价  "+p.optString("triggerPx")+"\n委托价  "+p.optString("orderPx")+
                    "\n数量  "+p.optString("sz")+" 张\n\n仅撤销此活动触发委托。")
                .setNegativeButton("取消",null).setPositiveButton("确认撤销",(d,w)->worker.execute(()->sendTriggerCancel(p,account,actionRevision,actionForegroundRevision))).show();});
        return ok().put("awaitingNativeConfirmation",true).put("previewId",p.getString("previewId"));
    }

    private void sendTriggerCancel(JSONObject p,String account,long rev,long fgRev){
        try{
            JSONObject key=credentials.read();if(!foreground||fgRev!=foregroundRevision||rev!=accountRevision||key==null||!account.equals(scope(key)))throw new IllegalStateException("应用或账户状态已变化");
            JSONObject current=exactAlgo(p.getString("instId"),p.getString("algoId"),key);
            if(!"trigger".equals(current.optString("ordType"))||!"live".equals(current.optString("state")))throw new IllegalStateException("触发委托状态已变化，未发送撤销");
            JSONArray cancelItems=new JSONArray().put(new JSONObject().put("instId",p.getString("instId")).put("algoId",p.getString("algoId")));
            JSONObject ack=request("POST","/api/v5/trade/cancel-algos",cancelItems,key).getJSONArray("data").getJSONObject(0);
            if(!"0".equals(ack.optString("sCode")))throw new Rejected(ack.optString("sMsg")+" ("+ack.optString("sCode")+")");
            JSONObject after=exactAlgo(p.getString("instId"),p.getString("algoId"),key);
            reportOrderAction(rev,"canceled".equals(after.optString("state"))?"交易所已确认撤销触发委托":"撤销请求已受理，交易所最终状态待刷新");
            activity.evaluateTradingCallback("window.onTradingStateChanged && window.onTradingStateChanged()");
        }catch(Exception e){reportOrderAction(rev,"触发委托撤销需核实 · "+e.getMessage());}
    }

    private void showProtectionConfirmation(JSONObject p,String account,long rev,long fgRev){
        String title="确认修改"+("slTriggerPx".equals(p.optString("field"))?"止损":"止盈")+"触发价";
        String feeSummary=p.optString("feeRate").isEmpty()?"手动价格（未按手续费换算）":"账户吃单费率  "+new BigDecimal(p.optString("feeRate")).multiply(BigDecimal.valueOf(100)).stripTrailingZeros().toPlainString()+"%（快捷价含开平双向手续费；未计滑点和资金费）";
        BigDecimal oldStop=decimalOrNull(p.optString("oldSlPx"));
        boolean loosens="slTriggerPx".equals(p.optString("field"))&&oldStop!=null&&("long".equals(p.optString("posSide"))?new BigDecimal(p.optString("newPx")).compareTo(oldStop)<0:new BigDecimal(p.optString("newPx")).compareTo(oldStop)>0);
        String summary="账户  "+p.optString("accountName")+"\n\n"+p.optString("instId")+" · 算法委托 "+p.optString("algoId")+
            "\n方向  "+("long".equals(p.optString("posSide"))?"多头":"空头")+"\n当前触发价  "+p.optString("oldPx")+
            "\n新触发价  "+p.optString("newPx")+"\n最新"+p.optString("triggerType")+"价  "+p.optString("lastPx")+
            "\n"+feeSummary+(loosens?"\n⚠ 新止损会放宽现有保护，最大亏损距离将增加。":"")+
            "\n\n确认后仅修改该算法委托的触发价，不发送平仓单。";
        activity.runOnUiThread(()->{if(activity.isFinishing()||activity.isDestroyed()||!foreground||fgRev!=foregroundRevision||rev!=accountRevision)return;
            new AlertDialog.Builder(activity).setTitle(title).setMessage(summary)
                .setNegativeButton("取消",(d,w)->reportOrderAction(rev,"已取消止盈止损修改"))
                .setOnCancelListener(d->reportOrderAction(rev,"已取消止盈止损修改"))
                .setPositiveButton("确认修改",(d,w)->worker.execute(()->sendProtectionAction(p,account,rev,fgRev))).show();});
    }

    private void sendProtectionAction(JSONObject p,String account,long rev,long fgRev){
        try{
            JSONObject key=credentials.read();if(!foreground||fgRev!=foregroundRevision||rev!=accountRevision||key==null||!account.equals(scope(key)))throw new IllegalStateException("应用或账户状态已变化，已取消修改");
            String inst=p.getString("instId"),algoId=p.getString("algoId"),field=p.getString("field");
            JSONObject current=exactAlgo(inst,algoId,key);requireLiveProtection(current);
            if(!sameOptionalDecimal(p.optString("oldPx"),current.optString(field))||!sameOptionalDecimal(p.optString("oldTpPx"),current.optString("tpTriggerPx","0"))||!sameOptionalDecimal(p.optString("oldSlPx"),current.optString("slTriggerPx","0"))||!p.optString("oldTpType").equals(current.optString("tpTriggerPxType","last"))||!p.optString("oldSlType").equals(current.optString("slTriggerPxType","last"))||!p.optString("state").equals(current.optString("state")))throw new IllegalStateException("委托已变化，未发送修改");
            BigDecimal sl=decimalOrNull(p.optString("slPx")),tp=decimalOrNull(p.optString("tpPx"));
            BigDecimal slQuote=sl==null?null:protectionQuote(inst,current.optString("slTriggerPxType","last"));
            BigDecimal tpQuote=tp==null?null:protectionQuote(inst,current.optString("tpTriggerPxType","last"));
            JSONObject position=protectionPosition(inst,p.getString("posSide"),key);
            if(!sameDecimal(p.getString("entryPx"),position.optString("avgPx")))throw new IllegalStateException("持仓均价已变化，未发送修改");
            validateProtectionPrices(p.getString("posSide"),slQuote,tpQuote,sl,tp);
            JSONObject payload=new JSONObject().put("algoId",algoId).put("instId",inst).put("cxlOnFail",false).put("reqId",UUID.randomUUID().toString().replace("-",""));
            if("slTriggerPx".equals(field))payload.put("newSlTriggerPx",p.getString("newPx")).put("newSlTriggerPxType",current.optString("slTriggerPxType","last"));
            else payload.put("newTpTriggerPx",p.getString("newPx")).put("newTpTriggerPxType",current.optString("tpTriggerPxType","last"));
            JSONObject ack=request("POST","/api/v5/trade/amend-algos",payload,key).getJSONArray("data").getJSONObject(0);
            if(!"0".equals(ack.optString("sCode")))throw new Rejected(ack.optString("sMsg")+" ("+ack.optString("sCode")+")");
            if(!foreground||fgRev!=foregroundRevision||rev!=accountRevision)throw new IllegalStateException("应用或账户状态已变化，交易所结果需刷新核对");
            JSONObject after=exactAlgo(inst,algoId,key);
            if(sameDecimal(p.getString("newPx"),after.optString(field)))reportOrderAction(rev,"交易所已确认新的止盈止损触发价");
            else reportOrderAction(rev,"修改请求已受理，交易所新触发价尚未确认；请刷新委托核对");
            activity.evaluateTradingCallback("window.onTradingStateChanged && window.onTradingStateChanged()");
        }catch(Exception e){reportOrderAction(rev,"止盈止损修改需核实 · "+e.getMessage());}
    }

    private JSONObject exactAlgo(String inst,String algoId,JSONObject key)throws Exception{
        JSONArray rows=get("/api/v5/trade/order-algo?algoId="+encode(algoId),key).optJSONArray("data");
        if(rows==null||rows.length()!=1)throw new IllegalStateException("算法委托不存在或返回不唯一");
        JSONObject row=rows.getJSONObject(0);if(!inst.equals(row.optString("instId"))||!algoId.equals(row.optString("algoId")))throw new IllegalStateException("交易所返回了其他算法委托");return row;
    }
    private static void requireLiveProtection(JSONObject algo){
        String type=algo.optString("ordType");if(!"live".equals(algo.optString("state"))||!("conditional".equals(type)||"oco".equals(type)))throw new IllegalStateException("仅支持活动中的固定止盈止损委托");
    }
    private BigDecimal protectionQuote(String inst,String type)throws Exception{
        String path;String field;
        if("mark".equals(type)){path="/api/v5/public/mark-price?instType=SWAP&instId="+encode(inst);field="markPx";}
        else if("index".equals(type)){String index=inst.substring(0,inst.length()-"-SWAP".length());path="/api/v5/market/index-tickers?instId="+encode(index);field="idxPx";}
        else if("last".equals(type)){path="/api/v5/market/ticker?instId="+encode(inst);field="last";}
        else throw new IllegalArgumentException("未知触发价类型");
        JSONArray rows=get(path,null).optJSONArray("data");if(rows==null||rows.length()!=1)throw new IllegalStateException("未取得触发价行情");
        JSONObject row=rows.getJSONObject(0);long ts=Long.parseLong(row.optString("ts","0"));if(ts<=0||Math.abs(System.currentTimeMillis()-ts)>15000)throw new IllegalStateException("触发价行情已过期，请刷新后重试");
        return number(row,field);
    }
    private JSONObject protectionPosition(String inst,String side,JSONObject key)throws Exception{
        JSONArray rows=get("/api/v5/account/positions?instType=SWAP&instId="+encode(inst),key).optJSONArray("data");
        if(rows!=null)for(int i=0;i<rows.length();i++){JSONObject row=rows.getJSONObject(i);String rowSide=row.optString("posSide");if((side.equals(rowSide)||("net".equals(rowSide)&&(("long".equals(side)&&new BigDecimal(row.optString("pos","0")).signum()>0)||("short".equals(side)&&new BigDecimal(row.optString("pos","0")).signum()<0))))&&new BigDecimal(row.optString("pos","0")).signum()!=0)return row;}
        throw new IllegalStateException("未找到对应方向的活动持仓，无法按持仓保护价修改");
    }
    private String resolveProtectionSide(String inst,JSONObject algo,JSONObject key)throws Exception{
        String side=algo.optString("posSide");if("long".equals(side)||"short".equals(side))return side;
        JSONArray rows=get("/api/v5/account/positions?instType=SWAP&instId="+encode(inst),key).optJSONArray("data");String found="";
        if(rows!=null)for(int i=0;i<rows.length();i++){JSONObject row=rows.getJSONObject(i);BigDecimal pos=new BigDecimal(row.optString("pos","0"));if(pos.signum()==0)continue;String current="short".equals(row.optString("posSide"))||("net".equals(row.optString("posSide"))&&pos.signum()<0)?"short":"long";if(!found.isEmpty()&&!found.equals(current))throw new IllegalStateException("多空持仓同时存在，请选择明确方向的止盈止损单");found=current;}
        if(found.isEmpty())throw new IllegalStateException("没有匹配的持仓，无法判断止盈止损方向");return found;
    }
    private BigDecimal protectionTakerFee(String inst,JSONObject key)throws Exception{
        String family=inst.substring(0,inst.length()-"-SWAP".length());JSONArray rows=get("/api/v5/account/trade-fee?instType=SWAP&instFamily="+encode(family),key).optJSONArray("data");
        java.util.HashSet<String> rates=new java.util.HashSet<>();
        if(rows!=null)for(int i=0;i<rows.length();i++){JSONArray groups=rows.getJSONObject(i).optJSONArray("feeGroup");if(groups!=null)for(int j=0;j<groups.length();j++){JSONObject g=groups.optJSONObject(j);if(g!=null&&!g.optString("taker").isEmpty())rates.add(g.optString("taker"));}}
        if(rates.size()!=1)throw new IllegalStateException("账户手续费分组不唯一或不可用，暂不能计算含双向手续费的快捷价");
        BigDecimal rate=new BigDecimal(rates.iterator().next()).abs();if(rate.compareTo(new BigDecimal("0.1"))>=0)throw new IllegalStateException("读取到的手续费率无效");return rate;
    }
    private static void validateProtectionPrices(String side,BigDecimal slQuote,BigDecimal tpQuote,BigDecimal stop,BigDecimal target){
        boolean valid= "long".equals(side)?(stop==null||slQuote!=null&&stop.compareTo(slQuote)<0)&&(target==null||tpQuote!=null&&target.compareTo(tpQuote)>0)
            :(target==null||tpQuote!=null&&target.compareTo(tpQuote)<0)&&(stop==null||slQuote!=null&&stop.compareTo(slQuote)>0);
        if(!valid)throw new IllegalArgumentException("新触发价与当前价不匹配：多头止损需低于当前价、止盈需高于当前价；空头止盈需低于当前价、止损需高于当前价。请调整价格后重试。");
    }
    private static BigDecimal decimalOrNull(String value){try{return value==null||value.isEmpty()||"0".equals(value)?null:new BigDecimal(value);}catch(Exception e){return null;}}
    private static boolean sameOptionalDecimal(String a,String b){if(a==null||a.isEmpty())a="0";if(b==null||b.isEmpty())b="0";return sameDecimal(a,b);}

    private void showActionConfirmation(JSONObject p,String account,long rev,long fgRev,JSONObject payload,String path){
        String title=path.endsWith("amend-order")?"确认修改委托价格":"确认撤销委托";
        String summary="账户  "+p.optString("accountName")+"\n\n"+p.optString("instId")+"  ·  委托 "+p.optString("ordId")+
            "\n方向  "+p.optString("side")+"\n当前价格  "+p.optString("oldPx")+"\n数量  "+p.optString("oldSz")+
            (p.has("newPx")?"\n新价格  "+p.optString("newPx"):"")+(p.has("newSz")?"\n调整后总数量  "+p.optString("newSz"):"")+"\n已成交  "+p.optString("accFillSz")+"\n\n仅对该原委托执行一次。";
        activity.runOnUiThread(()->{if(activity.isFinishing()||activity.isDestroyed()||!foreground||fgRev!=foregroundRevision||rev!=accountRevision)return;
            new AlertDialog.Builder(activity).setTitle(title).setMessage(summary)
            .setNegativeButton("取消",(d,w)->reportOrderAction(rev,"已取消操作确认"))
            .setOnCancelListener(d->reportOrderAction(rev,"已取消操作确认"))
            .setPositiveButton("确认",(d,w)->worker.execute(()->sendOrderAction(p,account,rev,fgRev,payload,path))).show();});
    }

    private void sendOrderAction(JSONObject p,String account,long rev,long fgRev,JSONObject payload,String path){
        try{
            JSONObject current=credentials.read();if(!foreground||fgRev!=foregroundRevision)throw new IllegalStateException("应用离开前台过，已取消操作");if(rev!=accountRevision||current==null||!account.equals(scope(current)))throw new IllegalStateException("账户已切换");
            checkActionSnapshot(p,exactOrder(p.getString("instId"),p.getString("ordId"),current));
            if(!foreground||fgRev!=foregroundRevision||rev!=accountRevision)throw new IllegalStateException("发送前应用或账户状态已变化");
            JSONObject ack=request("POST",path,payload,current).getJSONArray("data").getJSONObject(0);
            if(!"0".equals(ack.optString("sCode")))throw new Rejected(ack.optString("sMsg")+" ("+ack.optString("sCode")+")");
            // REST acknowledgement is not final state: query authoritative order and leave pending if unchanged/unknown.
            if(!foreground||fgRev!=foregroundRevision||rev!=accountRevision)throw new IllegalStateException("应用或账户状态已变化，交易所结果需刷新核对");
            JSONObject after=exactOrder(p.getString("instId"),p.getString("ordId"),current);
            String message;
            if ("cancel".equals(p.optString("action"))) {
                if (!sameDecimal(p.optString("accFillSz"),after.optString("accFillSz","0"))) message="撤单期间有新增成交，请核对剩余委托和持仓";
                else if ("canceled".equals(after.optString("state"))) message="交易所已确认撤单";
                else message="撤单请求已受理，交易所状态待刷新";
            } else if (sameDecimal(p.getString("newPx"),after.optString("px")) && sameDecimal(p.optString("newSz",p.optString("oldSz")),after.optString("sz"))) {
                message="交易所已确认新委托价和数量";
            } else {
                message="改单请求已受理，交易所尚未确认新价格和数量";
            }
            reportOrderAction(rev,message);
            activity.evaluateTradingCallback("window.onTradingStateChanged && window.onTradingStateChanged()");
        }catch(Exception e){reportOrderAction(rev,"订单操作需核实 · "+e.getMessage());}
    }
    private void reportOrderAction(long rev,String message){
        activity.evaluateTradingCallback("window.onOrderActionResult && window.onOrderActionResult("+rev+","+JSONObject.quote(message)+")");
    }
    private JSONObject exactOrder(String inst,String ord,JSONObject key)throws Exception{
        JSONObject r=get("/api/v5/trade/order?instId="+encode(inst)+"&ordId="+encode(ord),key);
        JSONArray d=r.getJSONArray("data");if(d.length()!=1)throw new IllegalStateException("委托不存在或返回不唯一");
        JSONObject o=d.getJSONObject(0);if(!inst.equals(o.optString("instId"))||!ord.equals(o.optString("ordId")))throw new IllegalStateException("交易所返回了其他委托");return o;
    }
    private static void requireUnfilled(JSONObject o){
        if(!"live".equals(o.optString("state")) || !"limit".equals(o.optString("ordType")) || !sameDecimal(o.optString("accFillSz"),"0"))
            throw new IllegalStateException("仅允许未成交的活动限价委托");
        if (!"buy".equals(o.optString("side")) && !"sell".equals(o.optString("side")))
            throw new IllegalStateException("委托方向无法核对");
        JSONArray aa=o.optJSONArray("attachAlgoOrds");
        if(aa!=null&&aa.length()>1||(!o.optString("slTriggerPx","").isEmpty()||!o.optString("tpTriggerPx","").isEmpty())&&aa==null)throw new IllegalStateException("无法安全验证附带止盈止损结构");
    }
    private static void requireCancelable(JSONObject o){
        String state=o.optString("state");
        if(!("live".equals(state)||"partially_filled".equals(state))||!"limit".equals(o.optString("ordType")))throw new IllegalStateException("仅允许操作有剩余数量的活动限价委托");
        if(new BigDecimal(o.optString("accFillSz","0")).compareTo(new BigDecimal(o.optString("sz","0")))>=0)throw new IllegalStateException("委托已全部成交");
    }
    private static void checkActionSnapshot(JSONObject plan,JSONObject order)throws Exception{
        if("chase".equals(plan.optString("action")))requireUnfilled(order);else requireCancelable(order);
        if(!plan.optString("instType").equals(order.optString("instType",plan.optString("instType")))||
                !sameDecimal(plan.optString("oldPx"),order.optString("px"))||!sameDecimal(plan.optString("oldSz"),order.optString("sz"))||
                !sameDecimal(plan.optString("accFillSz"),order.optString("accFillSz","0"))||!plan.optString("state").equals(order.optString("state"))||
                !plan.optString("side").equals(order.optString("side"))||!plan.optString("attachments").equals(attachmentSignature(order)))
            throw new IllegalStateException("委托状态或保护单已变化，请重新预览");
    }
    private static String attachmentSignature(JSONObject o){JSONArray a=o.optJSONArray("attachAlgoOrds");return (a==null?"[]":a.toString())+"|"+o.optString("slTriggerPx")+"|"+o.optString("tpTriggerPx");}
    private static boolean sameDecimal(String a,String b){try{return new BigDecimal(a).compareTo(new BigDecimal(b))==0;}catch(Exception e){return false;}}
    private static String swapInst(String inst){if(inst==null||!inst.matches("[A-Za-z0-9._-]{1,45}-USDT-SWAP"))throw new IllegalArgumentException("只支持 USDT SWAP 合约");return inst;}

    private void startFollowConfirmation(JSONObject p,String account,long rev,long fgRev){
        activity.runOnUiThread(()->{if(activity.isFinishing()||activity.isDestroyed()||!foreground||fgRev!=foregroundRevision)return;
            new AlertDialog.Builder(activity).setTitle("持续跟随买一/卖一")
                .setMessage("账户  "+p.optString("accountName")+"\n\n"+p.optString("instId")+" · 委托 "+p.optString("ordId")+
                    "\n原价格 "+p.optString("oldPx")+"\n原数量 "+p.optString("oldSz")+"\n止损 "+p.optString("stopPx")+" · 止盈 "+p.optString("targetPx")+
                    "\n\n仅在本应用前台，每 4 秒核验并修改此原委托；任何成交、状态不明或账户切换都会停止。")
                .setNegativeButton("取消",(d,w)->reportOrderAction(rev,"已取消启动跟随"))
                .setOnCancelListener(d->reportOrderAction(rev,"已取消启动跟随"))
                .setPositiveButton("开始跟随",(d,w)->worker.execute(()->{
                    if(!foreground||fgRev!=foregroundRevision||rev!=accountRevision||followActive)return;
                    try{JSONObject key=credentials.read();if(key==null||!account.equals(scope(key)))return;
                        JSONObject live=exactOrder(p.getString("instId"),p.getString("ordId"),key);requireUnfilled(live);
                        if(!p.optString("attachments").equals(attachmentSignature(live))||!sameDecimal(p.optString("oldPx"),live.optString("px"))||!sameDecimal(p.optString("oldSz"),live.optString("sz"))||!p.optString("side").equals(live.optString("side")))
                            throw new IllegalStateException("委托状态已变更，请重新预览");
                        long generation=activateFollow(p,live,account,rev,fgRev);
                        if (generation<0) return;
                        notifyFollow();
                        followTick(generation);
                    }catch(Exception e){reportOrderAction(rev,"无法启动委托跟随 · "+e.getMessage());}
                })).show();});
    }
    private synchronized long activateFollow(JSONObject plan,JSONObject live,String account,long rev,long fgRev) throws Exception {
        if (!foreground || fgRev!=foregroundRevision || rev!=accountRevision || followActive) return -1;
        followState=new JSONObject(plan.toString()).put("status","running").put("currentPx",live.getString("px")).put("currentSz",live.getString("sz"));
        followAccount=account;
        followRevision=rev;
        followForegroundRevision=fgRev;
        followMessage="";
        followGeneration++;
        followActive=true;
        return followGeneration;
    }
    private JSONObject orderFollowStatus(JSONObject args,String account)throws Exception{
        if(args.optLong("accountRevision",-1)!=accountRevision)throw new IllegalStateException("账户已切换");
        JSONObject visible=followState==null||followRevision!=accountRevision||!account.equals(followAccount)?null:new JSONObject(followState.toString());
        if(visible!=null)visible.put("status",followActive?"running":"stopped").put("message",followMessage);
        return ok().put("active",followActive).put("follow",visible==null?JSONObject.NULL:visible);
    }
    private JSONObject stopOrderFollow(JSONObject args)throws Exception{
        if(args.optLong("accountRevision",-1)!=accountRevision)throw new IllegalStateException("账户已切换");
        if(followActive&&(!followState.optString("ordId").equals(args.optString("ordId"))||!followState.optString("instId").equals(args.optString("instId"))))throw new IllegalArgumentException("委托身份不匹配");
        stopFollow("用户已停止");return ok().put("active",false);
    }
    private boolean canFollow(long generation) {
        return followActive && foreground && generation==followGeneration
            && followRevision==accountRevision && followForegroundRevision==foregroundRevision;
    }

    private void scheduleFollow(long generation) {
        if (!canFollow(generation)) return;
        Runnable next = () -> {
            if (!canFollow(generation)) return;
            try { worker.execute(() -> followTick(generation)); }
            catch (java.util.concurrent.RejectedExecutionException e) { stopFollow("委托跟随已停止"); }
        };
        followTimer = next;
        mainHandler.postDelayed(next,4000);
    }

    private void followTick(long generation) {
        if (!canFollow(generation)) return;
        try{
            JSONObject key=credentials.read();if(key==null||!followAccount.equals(scope(key)))throw new IllegalStateException("账户切换");
            String inst=followState.getString("instId"),ord=followState.getString("ordId");JSONObject live=exactOrder(inst,ord,key);requireUnfilled(live);
            if(!followState.optString("attachments").equals(attachmentSignature(live))||!followState.optString("side").equals(live.optString("side")))
                throw new IllegalStateException("保护单或方向变化");
            if(!sameDecimal(followState.optString("currentPx"),live.optString("px"))||!sameDecimal(followState.optString("currentSz"),live.optString("sz")))throw new IllegalStateException("委托被外部修改");
            JSONObject book=get("/api/v5/market/books?instId="+encode(inst)+"&sz=1",null).getJSONArray("data").getJSONObject(0);long ts=Long.parseLong(book.getString("ts"));
            if(Math.abs(System.currentTimeMillis()-ts)>5000)throw new IllegalStateException("盘口过期");
            BigDecimal quote=bestQuote(book,live.getString("side"));BigDecimal tick=number(followState,"tickSz");
            if(quote.remainder(tick).signum()!=0)throw new IllegalStateException("盘口价格不符合报价精度");
            BigDecimal stop=new BigDecimal(followState.getString("stopPx")),target=new BigDecimal(followState.getString("targetPx"));String side=live.getString("side");
            if(!betweenExits(side,quote,stop,target))throw new IllegalStateException("报价越过原止盈止损边界");
            BigDecimal oldPx=new BigDecimal(live.getString("px")), sz=new BigDecimal(live.getString("sz"));BigDecimal oldRisk=oldPx.subtract(stop).abs(),newRisk=quote.subtract(stop).abs();
            if(newRisk.compareTo(oldRisk)>0)sz=RrOrder.sizeAtOrBelowStopRisk(sz,oldRisk,newRisk,number(followState,"lotSz"),number(followState,"minSz"));
            if(sameDecimal(quote.toPlainString(),live.getString("px"))&&sameDecimal(sz.toPlainString(),live.getString("sz"))){scheduleFollow(generation);return;}
            if(!canFollow(generation)) return;
            if(Math.abs(System.currentTimeMillis()-ts)>5000)throw new IllegalStateException("发送前盘口已过期");
            JSONObject body=new JSONObject().put("instId",inst).put("ordId",ord).put("newPx",plain(quote)).put("newSz",plain(sz)).put("cxlOnFail",false)
                .put("reqId",UUID.randomUUID().toString().replace("-",""));
            JSONObject ack=request("POST","/api/v5/trade/amend-order",body,key).getJSONArray("data").getJSONObject(0);if(!"0".equals(ack.optString("sCode")))throw new IllegalStateException("改单拒绝："+ack.optString("sMsg"));
            JSONObject after=null;
            for (int read=0;read<3;read++) {
                if (!canFollow(generation)) return;
                after=exactOrder(inst,ord,key);
                requireUnfilled(after);
                if (!followState.optString("attachments").equals(attachmentSignature(after)) || !side.equals(after.optString("side")))
                    throw new IllegalStateException("回读时保护单或方向变化");
                if (sameDecimal(plain(quote),after.optString("px")) && sameDecimal(plain(sz),after.optString("sz"))) break;
                if (!sameDecimal(live.getString("px"),after.optString("px")) || !sameDecimal(live.getString("sz"),after.optString("sz")))
                    throw new IllegalStateException("回读价格或数量与原委托及请求不符");
                if (read<2) Thread.sleep(250);
            }
            if (!sameDecimal(plain(quote),after.optString("px")) || !sameDecimal(plain(sz),after.optString("sz")))
                throw new IllegalStateException("交易所尚未确认改单");
            followState.put("currentPx",after.getString("px")).put("currentSz",after.getString("sz"));
            activity.evaluateTradingCallback("window.onTradingStateChanged && window.onTradingStateChanged()");
            notifyFollow();
            scheduleFollow(generation);
        }catch(Exception e){
            if (canFollow(generation)) stopFollow("跟随已停止："+e.getMessage());
            activity.evaluateTradingCallback("window.onTradingStateChanged && window.onTradingStateChanged()");
        }
    }
    private synchronized void stopFollow(String reason){if(!followActive)return;followActive=false;followGeneration++;followMessage=reason;Runnable timer=followTimer;followTimer=null;if(timer!=null)mainHandler.removeCallbacks(timer);notifyFollow();}
    private static boolean betweenExits(String side,BigDecimal price,BigDecimal stop,BigDecimal target){
        return "buy".equals(side) ? stop.compareTo(price)<0 && price.compareTo(target)<0 : target.compareTo(price)<0 && price.compareTo(stop)<0;
    }
    private void notifyFollow(){activity.evaluateTradingCallback("window.onOrderFollowChanged && window.onOrderFollowChanged()");}
    private static JSONObject singleRrExit(JSONObject o){JSONArray a=o.optJSONArray("attachAlgoOrds");if(a==null||a.length()!=1)return null;JSONObject x=a.optJSONObject(0);if(x==null||!x.has("slTriggerPx")||!x.has("tpTriggerPx")||!"last".equals(x.optString("slTriggerPxType"))||!"last".equals(x.optString("tpTriggerPxType")))return null;return x;}
    private static BigDecimal bestQuote(JSONObject book,String side)throws Exception{String field="buy".equals(side)?"bids":"asks";JSONArray levels=book.optJSONArray(field);if(levels==null||levels.length()==0)throw new IllegalStateException("盘口为空");JSONArray first=levels.getJSONArray(0);BigDecimal px=new BigDecimal(first.getString(0)),sz=new BigDecimal(first.getString(1));if(px.signum()<=0||sz.signum()<=0)throw new IllegalStateException("盘口无效");JSONArray opposing=book.optJSONArray("buy".equals(side)?"asks":"bids");if(opposing==null||opposing.length()==0)throw new IllegalStateException("对手盘口为空");BigDecimal other=new BigDecimal(opposing.getJSONArray(0).getString(0));if("buy".equals(side)?px.compareTo(other)>=0:px.compareTo(other)<=0)throw new IllegalStateException("盘口交叉");return px;}

    private JSONObject accountConfig(JSONObject key) throws Exception {
        return get("/api/v5/account/config",key).getJSONArray("data").getJSONObject(0);
    }

    private static String plainInstrumentType(String type){if(!("SPOT".equals(type)||"SWAP".equals(type)||"FUTURES".equals(type)||"OPTION".equals(type)))throw new IllegalArgumentException("不支持的产品类型");return type;}
    private static void validatePlainInstrument(String type,String inst){
        if(inst.length()>56)throw new IllegalArgumentException("合约代码过长");
        if("SPOT".equals(type)&&inst.matches("[A-Z0-9]+-[A-Z0-9]+"))return;
        if("SWAP".equals(type)&&inst.matches("[A-Z0-9]+-[A-Z0-9_]+-SWAP"))return;
        if("FUTURES".equals(type)&&inst.matches("[A-Z0-9]+-[A-Z0-9_]+-(?:[0-9]{6}|XPERP)"))return;
        if("OPTION".equals(type)&&inst.matches("[A-Z0-9]+-[A-Z0-9_]+-[0-9]{6}-[0-9]+(?:\\.[0-9]+)?-[CP]"))return;
        throw new IllegalArgumentException("该品种不在普通委托允许范围");
    }

    private static boolean isDerivative(String type){return "SWAP".equals(type)||"FUTURES".equals(type);}

    private JSONObject livePlainSpec(String type,String inst)throws Exception{
        JSONArray rows=get("/api/v5/public/instruments?instType="+type+"&instId="+encode(inst),null).getJSONArray("data");
        for(int i=0;i<rows.length();i++){
            JSONObject spec=rows.getJSONObject(i);
            if(inst.equals(spec.optString("instId"))&&type.equals(spec.optString("instType"))&&"live".equals(spec.optString("state")))return spec;
        }
        throw new IllegalArgumentException("合约不存在或当前不可交易");
    }

    private BigDecimal plainPriceTick(JSONObject spec,String type,String inst,BigDecimal price)throws Exception{
        if(!"OPTION".equals(type))return number(spec,"tickSz");
        String family=spec.optString("instFamily");
        if(family.isEmpty())family=inst.substring(0,inst.indexOf('-',inst.indexOf('-')+1));
        JSONArray families=get("/api/v5/public/instrument-tick-bands?instType=OPTION&instFamily="+encode(family),null).getJSONArray("data");
        for(int i=0;i<families.length();i++){
            JSONObject entry=families.getJSONObject(i);
            if(!family.equals(entry.optString("instFamily",family)))continue;
            JSONArray bands=entry.getJSONArray("tickBand");
            for(int j=0;j<bands.length();j++){
                JSONObject band=bands.getJSONObject(j);
                BigDecimal low=new BigDecimal(band.getString("minPx"));
                String high=band.optString("maxPx","");
                if(price.compareTo(low)>=0&&(high.isEmpty()||price.compareTo(new BigDecimal(high))<0))return number(band,"tickSz");
            }
        }
        throw new IllegalArgumentException("期权价格不在交易所报价档位内");
    }

    private JSONObject preparePlainLimitOrder(JSONObject p,JSONObject key,String account)throws Exception{
        plainDraft=null;
        if(!foreground)throw new IllegalStateException("请在前台核对委托");
        long previewForeground=foregroundRevision;
        long previewRevision=accountRevision;
        String type=p.getString("instType"),inst=p.getString("instId"),side=p.getString("side");
        String ordType=p.optString("ordType","limit");
        if(!("SPOT".equals(type)||"SWAP".equals(type)||"FUTURES".equals(type)||"OPTION".equals(type))||!("buy".equals(side)||"sell".equals(side))||!("limit".equals(ordType)||"market".equals(ordType)))
            throw new IllegalArgumentException("产品类型或买卖方向无效");
        validatePlainInstrument(type,inst);
        boolean market="market".equals(ordType);
        String intent=p.optString("intent",isDerivative(type)?"":"open");
        if(!"open".equals(intent)&&!(isDerivative(type)&&"close".equals(intent)))throw new IllegalArgumentException("持仓动作不适用于当前产品");
        if(market&&"OPTION".equals(type))throw new IllegalArgumentException("期权不支持市价委托");
        JSONObject spec=livePlainSpec(type,inst);
        BigDecimal px=market?null:number(p,"px"),sz=number(p,"sz"),lot=number(spec,"lotSz"),min=number(spec,"minSz");
        if(!market){
            BigDecimal tick=plainPriceTick(spec,type,inst,px);
            if(px.signum()<=0||px.remainder(tick).signum()!=0)throw new IllegalArgumentException("价格须符合最小报价单位 "+tick);
        }
        if(sz.signum()<=0||sz.remainder(lot).signum()!=0||sz.compareTo(min)<0)throw new IllegalArgumentException("数量须符合最小委托量 "+min+" 和数量步长 "+lot);
        // The SPOT maxMktSz is in quote currency; market tickets use base currency.
        String maxText=market&&"SPOT".equals(type)?"":spec.optString(market?"maxMktSz":"maxLmtSz","");
        if(!maxText.isEmpty()){BigDecimal max=new BigDecimal(maxText);if(max.signum()>0&&sz.compareTo(max)>0)throw new IllegalArgumentException("数量超过单笔委托上限 "+max);}
        JSONObject cfg=accountConfig(key);String posMode=cfg.optString("posMode");
        String mode="SPOT".equals(type)?"cash":p.optString("tdMode","cross");
        JSONObject result=ok().put("previewId",UUID.randomUUID().toString()).put("instType",type).put("instId",inst).put("side",side)
            .put("tdMode",mode).put("ordType",ordType).put("sz",plain(sz)).put("intent",intent).put("posMode",posMode);
        if(!market)result.put("px",plain(px));
        if(isDerivative(type)){
            if(!("cross".equals(mode)||"isolated".equals(mode)))throw new IllegalArgumentException("保证金模式无效");
            if(!("net_mode".equals(posMode)||"long_short_mode".equals(posMode)))throw new IllegalArgumentException("无法确认账户持仓模式");
            String expected="net_mode".equals(posMode)?"net":("close".equals(intent)?("buy".equals(side)?"short":"long"): ("buy".equals(side)?"long":"short"));
            String pos=p.getString("posSide");if(!expected.equals(pos))throw new IllegalArgumentException("持仓方向与账户持仓模式、委托方向不匹配");
            result.put("posSide",pos);
            checkPlainPosition(result,key);
        }else if("OPTION".equals(type)){
            if(!"cross".equals(mode))throw new IllegalArgumentException("期权限价单仅支持全仓模式");
            if(!("net_mode".equals(posMode)||"long_short_mode".equals(posMode)))throw new IllegalArgumentException("无法确认期权账户持仓模式");
            // Option buy/sell has no exchange-enforced reduce-only mode.
        }
        if(!foreground||previewForeground!=foregroundRevision||previewRevision!=accountRevision)throw new IllegalStateException("应用或账户已变化，请重新预览");
        plainDraft=result;plainDraftAccount=account;plainDraftRevision=previewRevision;plainDraftTime=SystemClock.elapsedRealtime();plainDraftForegroundRevision=previewForeground;
        result.put("accountName",credentials.activeName()).put("accountRevision",accountRevision);
        return result;
    }

    private JSONObject confirmPlainLimitOrder(JSONObject args,JSONObject key,String account)throws Exception{
        if(plainDraft==null||!account.equals(plainDraftAccount)||!plainDraft.getString("previewId").equals(args.optString("previewId"))||
                plainDraftRevision!=accountRevision||plainDraftForegroundRevision!=foregroundRevision||SystemClock.elapsedRealtime()-plainDraftTime>120000||args.optLong("accountRevision",-1)!=plainDraftRevision)
            throw new IllegalArgumentException("普通委托预览已过期或账户已切换，请重新核对");
        if(!plainConfirmingId.isEmpty())throw new IllegalStateException("上一笔普通委托仍在确认或核实中");
        final JSONObject plan=new JSONObject(plainDraft.toString());plainDraft=null;
        final long confirmRevision=plainDraftRevision;
        final long confirmForegroundRevision=plainDraftForegroundRevision;
        final long confirmTime=plainDraftTime;
        if(!foreground)throw new IllegalStateException("应用不在前台，已拒绝提交");
        plainConfirmingId=plan.getString("previewId");
        String message="账户  "+credentials.activeName()+"\n\n"+plan.getString("instId")+" · "+plan.getString("instType")+" · "+plan.getString("intent")+
            "\n\n"+("buy".equals(plan.getString("side"))?"买入":"卖出")+" "+("market".equals(plan.optString("ordType"))?"市价":"限价 "+plan.optString("px"))+"\n数量 "+plan.getString("sz")+"\n交易模式 "+plan.getString("tdMode")+
            (plan.has("posSide")?"\n持仓方向 "+plan.getString("posSide"):"")+"\n\n"+("OPTION".equals(plan.optString("instType"))?"期权普通买卖，成交可能改变持仓方向。":"普通委托，不附带止盈止损。");
        activity.runOnUiThread(()->{
            if(activity.isFinishing()||activity.isDestroyed()||!foreground||confirmForegroundRevision!=foregroundRevision||confirmRevision!=accountRevision){clearPlainConfirm(plan.optString("previewId"));return;}
            AlertDialog dialog=new AlertDialog.Builder(activity).setTitle("确认提交委托").setMessage(message)
                .setNegativeButton("取消",(d,w)->worker.execute(()->clearPlainConfirm(plan.optString("previewId"))))
                .setPositiveButton("提交委托",(d,w)->worker.execute(()->sendPlainLimitOrder(plan,account,confirmRevision,confirmForegroundRevision,confirmTime)))
                .setOnCancelListener(d->worker.execute(()->clearPlainConfirm(plan.optString("previewId"))))
                .create();dialog.show();
        });
        return ok().put("awaitingNativeConfirmation",true).put("instId",plan.getString("instId"));
    }

    private void sendPlainLimitOrder(JSONObject plan,String account,long revision,long expectedForegroundRevision,long previewTime){
        String id="PL"+UUID.randomUUID().toString().replace("-","").substring(0,30);
        String journalKey="plain_"+account;
        try{
            JSONObject current=credentials.read();if(revision!=accountRevision||expectedForegroundRevision!=foregroundRevision||!foreground||SystemClock.elapsedRealtime()-previewTime>120000||current==null||!account.equals(scope(current)))throw new IllegalStateException("预览、账户或应用状态已变化，拒绝提交");
            JSONObject previous=readPlainRecord(journalKey);String oldState=previous.optString("state");if("sending".equals(oldState)||"unknown".equals(oldState))throw new IllegalStateException("上一笔提交结果待核实，请先查单");
            if(!"SPOT".equals(plan.getString("instType"))){
                String liveMode=accountConfig(current).optString("posMode");
                if(!liveMode.equals(plan.optString("posMode")))throw new IllegalStateException("账户持仓模式已变化，拒绝提交，请重新预览");
            }
            if(isDerivative(plan.getString("instType")))checkPlainPosition(plan,current);
            JSONObject body=new JSONObject().put("instId",plan.getString("instId")).put("tdMode",plan.getString("tdMode"))
                .put("side",plan.getString("side")).put("ordType",plan.optString("ordType","limit")).put("sz",plan.getString("sz")).put("clOrdId",id);
            if(plan.has("px"))body.put("px",plan.getString("px"));
            if("SPOT".equals(plan.getString("instType"))&&"market".equals(plan.optString("ordType")))body.put("tgtCcy","base_ccy").put("banAmend",true);
            if(plan.has("posSide"))body.put("posSide",plan.getString("posSide"));
            if("SWAP".equals(plan.getString("instType"))||"FUTURES".equals(plan.getString("instType"))){
                if("close".equals(plan.getString("intent"))&&"net_mode".equals(plan.getString("posMode")))body.put("reduceOnly",true);
            }
            if(revision!=accountRevision||expectedForegroundRevision!=foregroundRevision||!foreground||SystemClock.elapsedRealtime()-previewTime>120000)throw new IllegalStateException("发送前应用或账户已变化，请重新预览");
            writePlainRecord(journalKey,new JSONObject().put("instType",plan.getString("instType")).put("instId",plan.getString("instId"))
                .put("side",plan.getString("side")).put("ordType",plan.getString("ordType")).put("px",plan.optString("px","")).put("sz",plan.getString("sz")).put("clOrdId",id).put("state","sending"));
            JSONObject response=request("POST","/api/v5/trade/order",body,current);JSONObject ack=response.getJSONArray("data").getJSONObject(0);
            if(!"0".equals(ack.optString("sCode"))){writePlainRecord(journalKey,readPlainRecord(journalKey).put("state","rejected").put("message",ack.optString("sMsg")));throw new IllegalStateException("委托被拒绝："+ack.optString("sMsg")+" ("+ack.optString("sCode")+"); clOrdId="+id);}
            if(ack.optString("ordId").isEmpty())throw new IllegalStateException("交易所未返回委托编号；结果待核实 clOrdId="+id);
            writePlainRecord(journalKey,readPlainRecord(journalKey).put("ordId",ack.getString("ordId")).put("state","accepted"));
            activity.runOnUiThread(()->Toast.makeText(activity,"委托已受理："+ack.optString("ordId"),Toast.LENGTH_LONG).show());
        }catch(Exception e){try{JSONObject row=readPlainRecord(journalKey);if("sending".equals(row.optString("state")))writePlainRecord(journalKey,row.put("state","unknown").put("message",e.getMessage()));}catch(Exception ignored){}activity.runOnUiThread(()->Toast.makeText(activity,"委托结果："+e.getMessage(),Toast.LENGTH_LONG).show());}
        finally{clearPlainConfirm(plan.optString("previewId"));activity.evaluateTradingCallback("window.onPlainOrderChanged?.()");}
    }

    private void clearPlainConfirm(String id){if(id.equals(plainConfirmingId))plainConfirmingId="";}
    private void checkPlainPosition(JSONObject plan,JSONObject key)throws Exception{
        boolean close="close".equals(plan.getString("intent")), net="net_mode".equals(plan.getString("posMode"));
        if(!close&&!net)return;
        String inst=plan.getString("instId"),type=plan.getString("instType"),posSide=plan.getString("posSide");
        boolean buy="buy".equals(plan.getString("side"));
        BigDecimal requested=number(plan,"sz");
        JSONArray rows=get("/api/v5/account/positions?instType="+type+"&instId="+encode(inst),key).getJSONArray("data");
        int matching=0;
        for(int i=0;i<rows.length();i++){
            JSONObject row=rows.getJSONObject(i);
            if(!inst.equals(row.optString("instId"))||!plan.getString("tdMode").equals(row.optString("mgnMode"))||!posSide.equals(row.optString("posSide")))continue;
            BigDecimal live=new BigDecimal(row.optString("pos","0"));
            if(live.signum()==0)continue;
            boolean opposite=net?(buy?live.signum()<0:live.signum()>0):(buy?"short".equals(posSide):"long".equals(posSide));
            if(!close&&opposite)throw new IllegalStateException("净仓下此方向会减少现有仓位，请选择平仓");
            if(close&&opposite&&availablePosition(row,live).compareTo(requested)>=0)matching++;
        }
        if(close&&matching!=1)throw new IllegalStateException("无法核对方向、保证金模式或最新可平数量，请刷新持仓");
    }
    private static BigDecimal availablePosition(JSONObject row,BigDecimal live){
        String available=row.optString("availPos","");
        return available.isEmpty()?live.abs():live.abs().min(new BigDecimal(available).abs());
    }
    private JSONObject readPlainRecord(String key)throws Exception{return new JSONObject(journal.getString(key,"{}"));}
    private void writePlainRecord(String key,JSONObject row)throws Exception{if(!journal.edit().putString(key,row.toString()).commit())throw new IllegalStateException("普通委托状态写入失败");}
    private JSONObject plainOrderStatus(JSONObject args,JSONObject key,String account)throws Exception{
        String jk="plain_"+account;JSONObject row=readPlainRecord(jk);String inst=row.optString("instId"),id=row.optString("clOrdId");
        if(inst.isEmpty()||id.isEmpty())return ok().put("order",JSONObject.NULL);
        if(args.has("clOrdId")&&(!inst.equals(args.optString("instId"))||!id.equals(args.optString("clOrdId"))))throw new IllegalArgumentException("普通委托查询标识无效");
        if(!"sending".equals(row.optString("state"))&&!"unknown".equals(row.optString("state")))return ok().put("order",row);
        JSONObject response;
        try{response=get("/api/v5/trade/order?instId="+encode(inst)+"&clOrdId="+encode(id),key);}
        catch(Exception e){return ok().put("order",row).put("pendingVerification",true);}
        JSONArray data=response.optJSONArray("data");
        if(data==null||data.length()==0)return ok().put("order",row).put("pendingVerification",true);
        JSONObject remote=data.getJSONObject(0);if(!inst.equals(remote.optString("instId"))||!id.equals(remote.optString("clOrdId")))throw new IllegalStateException("交易所返回了其他委托");
        writePlainRecord(jk,row.put("ordId",remote.optString("ordId")).put("state",remote.optString("state")).put("accFillSz",remote.optString("accFillSz","0")));
        return ok().put("order",remote);
    }

    private JSONObject triggerOrderStatus(JSONObject args,JSONObject key,String account)throws Exception{
        JSONObject row=readRecord(account);String inst=row.optString("instId"),id=row.optString("clOrdId");
        if(!"trigger".equals(row.optString("ordType"))||inst.isEmpty()||id.isEmpty())return ok().put("order",JSONObject.NULL);
        if(args.has("instId")&&(!inst.equals(args.optString("instId"))||!id.equals(args.optString("algoClOrdId"))))throw new IllegalArgumentException("触发委托查询标识无效");
        String algoId=row.optString("algoId");
        if(!algoId.isEmpty()){
            try{JSONObject remote=exactAlgo(inst,algoId,key);if(!id.equals(remote.optString("algoClOrdId")))throw new IllegalStateException("交易所返回了其他触发委托");
                writePlainRecord(account,row.put("state",remote.optString("state")).put("message",remote.optString("state")).put("algoId",algoId));
                return ok().put("order",remote);
            }catch(Exception e){return ok().put("order",row).put("pendingVerification",true);}
        }
        // Ambiguous POST result: reconcile by the original client ID. Never submit it again.
        JSONArray pending=get("/api/v5/trade/orders-algo-pending?ordType=trigger&instType=SWAP&instId="+encode(inst)+"&limit=100",key).optJSONArray("data");
        if(pending!=null)for(int i=0;i<pending.length();i++){JSONObject remote=pending.getJSONObject(i);if(id.equals(remote.optString("algoClOrdId"))){
            String found=remote.optString("algoId");if(found.isEmpty())return ok().put("order",row).put("pendingVerification",true);
            writePlainRecord(account,row.put("algoId",found).put("state",remote.optString("state")).put("message",remote.optString("state")));
            return ok().put("order",remote);
        }}
        JSONArray history=get("/api/v5/trade/orders-algo-history?ordType=trigger&instType=SWAP&instId="+encode(inst)+"&limit=100",key).optJSONArray("data");
        if(history!=null)for(int i=0;i<history.length();i++){JSONObject remote=history.getJSONObject(i);if(id.equals(remote.optString("algoClOrdId"))){
            String found=remote.optString("algoId");if(found.isEmpty())return ok().put("order",row).put("pendingVerification",true);
            writePlainRecord(account,row.put("algoId",found).put("state",remote.optString("state")).put("message",remote.optString("state")));
            return ok().put("order",remote);
        }}
        return ok().put("order",row).put("pendingVerification",true);
    }

    private JSONObject prepare(JSONObject p, JSONObject key, String account) throws Exception {
        draft = null;
        String inst = p.getString("instId"), side = p.getString("side"), mode = p.getString("tdMode");
        if (!inst.matches("[A-Za-z0-9._-]{1,45}-USDT-SWAP") ||
                !("buy".equals(side) || "sell".equals(side)) || !("cross".equals(mode) || "isolated".equals(mode))) {
            throw new IllegalArgumentException("合约、方向或保证金模式无效");
        }
        String orderType=p.optString("ordType","limit");
        if (!"limit".equals(orderType) && !"trigger".equals(orderType)) throw new IllegalArgumentException("委托类型无效");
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
        BigDecimal px, sl, tp=null, risk=number(p,"riskUsdt"), sizingPx;
        BigDecimal tick=number(spec,"tickSz");
        String triggerText="",orderPxText="";
        if ("trigger".equals(orderType)) {
            BigDecimal trigger=number(p,"triggerPx");
            String rawOrderPx=p.optString("orderPx", "-1");
            BigDecimal orderPx="-1".equals(rawOrderPx)?null:new BigDecimal(rawOrderPx);
            sl=number(p,"slTriggerPx");
            String tpText=p.optString("tpTriggerPx","");
            if(!tpText.isEmpty())tp=number(new JSONObject().put("v",tpText),"v");
            if(trigger.remainder(tick).signum()!=0||sl.remainder(tick).signum()!=0||orderPx!=null&&orderPx.remainder(tick).signum()!=0||tp!=null&&tp.remainder(tick).signum()!=0)
                throw new IllegalArgumentException("价格须为最小报价单位 "+tick+" 的整数倍");
            if(orderPx!=null&&orderPx.signum()<=0)throw new IllegalArgumentException("触发委托限价必须大于零，市价请使用 -1");
            if(orderPx!=null&&("buy".equals(side)?trigger.compareTo(orderPx)<=0:trigger.compareTo(orderPx)>=0))
                throw new IllegalArgumentException("按 OKX 规则，买入触发价须高于触发后限价，卖出触发价须低于触发后限价");
            BigDecimal last=protectionQuote(inst,"last");
            if("buy".equals(side)?trigger.compareTo(last)<=0:trigger.compareTo(last)>=0)throw new IllegalArgumentException("开仓触发价须位于当前最新价的触发方向");
            sizingPx=orderPx==null?trigger:("buy".equals(side)?trigger.max(orderPx):trigger.min(orderPx));
            if("buy".equals(side)?sl.compareTo(sizingPx)>=0:sl.compareTo(sizingPx)<=0)throw new IllegalArgumentException("止损价与触发开仓方向不匹配");
            if(tp!=null&&("buy".equals(side)?tp.compareTo(sizingPx)<=0:tp.compareTo(sizingPx)>=0))throw new IllegalArgumentException("止盈价与触发开仓方向不匹配");
            triggerText=plain(trigger);orderPxText=orderPx==null?"-1":plain(orderPx);
        } else {
            px=number(p,"px");sl=number(p,"slTriggerPx");tp=number(p,"tpTriggerPx");sizingPx=px;
            for(BigDecimal price:new BigDecimal[]{px,sl,tp})if(price.remainder(tick).signum()!=0)throw new IllegalArgumentException("价格须为最小报价单位 "+tick+" 的整数倍");
            if ("buy".equals(side) ? !(sl.compareTo(px)<0 && tp.compareTo(px)>0) : !(tp.compareTo(px)<0 && sl.compareTo(px)>0)) throw new IllegalArgumentException("请核对多空方向与止损止盈价");
        }
        BigDecimal distance=sizingPx.subtract(sl).abs(), ct=number(spec,"ctVal");
        BigDecimal mult=spec.optString("ctMult").isEmpty()?BigDecimal.ONE:number(spec,"ctMult");
        String maxField="trigger".equals(orderType)&&"-1".equals(orderPxText)?"maxMktSz":"maxLmtSz";
        BigDecimal sz=RrOrder.contracts(risk,distance,ct,mult,number(spec,"lotSz"),number(spec,"minSz"),number(spec,maxField));
        JSONObject result=ok().put("previewId",UUID.randomUUID().toString()).put("instId",inst)
            .put("ordType",orderType).put("side",side).put("tdMode",mode).put("posSide",pos).put("px",plain(sizingPx)).put("slTriggerPx",plain(sl))
            .put("tpTriggerPx",tp==null?"":plain(tp)).put("sz",plain(sz)).put("coinQty",plain(sz.multiply(ct).multiply(mult)))
            .put("coinCcy",spec.getString("ctValCcy")).put("riskDistance",plain(distance))
            .put("riskUsdt",plain(sz.multiply(distance).multiply(ct).multiply(mult)));
        if("trigger".equals(orderType))result.put("triggerPx",triggerText).put("orderPx",orderPxText).put("lastPx",plain(protectionQuote(inst,"last")));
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
        boolean trigger="trigger".equals(plan.optString("ordType"));
        JSONObject record=new JSONObject().put("instId",plan.getString("instId")).put("clOrdId",id)
            .put("ordType",plan.optString("ordType","limit"))
            .put("state","confirming").put("message","等待本机确认");
        save(account,record);
        String message="账户  "+draftName+"\n\n"+plan.getString("instId")+"  ·  "+("buy".equals(plan.getString("side"))?"买入开多":"卖出开空")
            +"  ·  "+("cross".equals(plan.getString("tdMode"))?"全仓":"逐仓")
            +(trigger?"\n\n触发价  "+plan.getString("triggerPx")+"\n触发后限价  "+("-1".equals(plan.getString("orderPx"))?"市价":"FOK "+plan.getString("orderPx")):"\n\n限价    "+plan.getString("px"))
            +"\n数量    "+plan.getString("coinQty")+" "+plan.getString("coinCcy")+" ("+plan.getString("sz")+" 张)"
            +"\n止损    "+plan.getString("slTriggerPx")+"\n止盈    "+plan.getString("tpTriggerPx")
            +"\n止损价差    "+plan.getString("riskDistance")+" USDT"
            +"\n价差风险    "+plan.getString("riskUsdt")+" USDT\n\n"+(trigger?"由 OKX 最新价触发；止损保护必填，止盈可选。仅在交易所确认后显示为活动委托。":"止盈止损使用 OKX 最新价触发。可在账户页查看入场委托状态。");
        activity.runOnUiThread(()->{
            if(activity.isFinishing()||activity.isDestroyed()){cancel(account,id);return;}
            AlertDialog dialog=new AlertDialog.Builder(activity).setTitle(trigger?"提交 OKX 实盘触发委托":"提交 OKX 实盘限价单").setMessage(message)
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
            JSONObject response=request("POST", "trigger".equals(plan.optString("ordType"))?"/api/v5/trade/order-algo":"/api/v5/trade/order",payload,current);
            JSONObject ack=response.getJSONArray("data").getJSONObject(0);
            String sCode=ack.optString("sCode");
            if (!"0".equals(sCode)) {
                boolean uncertain="50004".equals(sCode)||"50026".equals(sCode)||"51603".equals(sCode);
                throw new Rejected(ack.optString("sMsg")+" ("+sCode+")",uncertain);
            }
            String remoteId=ack.optString("ordId");if(remoteId.isEmpty())remoteId=ack.optString("algoId");
            if(remoteId.isEmpty()) throw new IllegalStateException("交易所尚未返回委托编号");
            status(account,id,"accepted","交易所已受理，委托号 "+remoteId);
            if("trigger".equals(plan.optString("ordType")))statusRemoteId(account,id,remoteId);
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
    private void statusRemoteId(String account,String id,String remoteId)throws Exception{
        JSONObject row=readRecord(account);if(!id.equals(row.optString("clOrdId")))return;
        save(account,row.put("algoId",remoteId));
    }

    private JSONObject get(String path,JSONObject key) throws Exception {return request("GET",path,null,key);}
    private JSONObject request(String method,String path,Object body,JSONObject key) throws Exception {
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
        stopFollow("账户凭据已变化");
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
