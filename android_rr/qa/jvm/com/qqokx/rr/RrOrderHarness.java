package com.qqokx.rr;

import java.math.BigDecimal;
import java.util.Base64;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.json.JSONArray;
import org.json.JSONObject;

/** Exercises the production JVM-only RR order helpers with deterministic fixtures. */
public final class RrOrderHarness {
    public static void main(String[] args) throws Exception {
        signatureMatchesOkxHmac();
        sizingRespectsRiskLotAndLimits();
        amendmentCannotWidenTotalStopRisk();
        payloadContainsLimitAndAttachedLastExitOrders();
        System.out.println("PASS: RrOrder production JVM helper checks");
    }
    private static void signatureMatchesOkxHmac() throws Exception {
        String ts="2026-12-01T00:00:00.000Z", method="POST", path="/api/v5/trade/order";
        String body="{\"x\":1}", secret="fixture-secret";
        Mac mac=Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secret.getBytes(java.nio.charset.StandardCharsets.UTF_8),"HmacSHA256"));
        String expected=Base64.getEncoder().encodeToString(mac.doFinal((ts+method+path+body).getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        check(expected.equals(RrOrder.signature(ts,method,path,body,secret)),"signature mismatch");
    }
    private static void sizingRespectsRiskLotAndLimits() {
        BigDecimal size=RrOrder.contracts(new BigDecimal("20"),new BigDecimal("3.3"),new BigDecimal("0.1"),
                BigDecimal.ONE,new BigDecimal("0.1"),new BigDecimal("0.1"),new BigDecimal("100"));
        check(size.compareTo(new BigDecimal("60.6"))==0,"lot rounding mismatch: "+size);
        check(size.multiply(new BigDecimal("3.3")).multiply(new BigDecimal("0.1")).compareTo(new BigDecimal("20"))<=0,"risk overrun");
        expectIllegal(() -> RrOrder.contracts(new BigDecimal("0.1"),new BigDecimal("10"),BigDecimal.ONE,
                BigDecimal.ONE,new BigDecimal("1"),new BigDecimal("1"),new BigDecimal("100")));
        expectIllegal(() -> RrOrder.contracts(new BigDecimal("1000"),BigDecimal.ONE,BigDecimal.ONE,
                BigDecimal.ONE,BigDecimal.ONE,BigDecimal.ONE,new BigDecimal("10")));
    }
    private static void payloadContainsLimitAndAttachedLastExitOrders() throws Exception {
        JSONObject preview=new JSONObject().put("instId","BTC-USDT-SWAP").put("tdMode","cross")
                .put("posSide","long").put("side","buy").put("px","60000")
                .put("sz","0.1").put("slTriggerPx","59000").put("tpTriggerPx","62000");
        JSONObject payload=RrOrder.payload(preview,"RRfixture");
        check("limit".equals(payload.getString("ordType")),"not limit");
        check("RRfixture".equals(payload.getString("clOrdId")),"clOrdId missing");
        JSONArray exits=payload.getJSONArray("attachAlgoOrds");
        check(exits.length()==1,"expected one attached algo group");
        JSONObject exit=exits.getJSONObject(0);
        check("last".equals(exit.getString("slTriggerPxType"))&&"-1".equals(exit.getString("slOrdPx")),"SL payload mismatch");
        check("last".equals(exit.getString("tpTriggerPxType"))&&"-1".equals(exit.getString("tpOrdPx")),"TP payload mismatch");
    }
    private static void amendmentCannotWidenTotalStopRisk() {
        BigDecimal size = new BigDecimal("1.7"), distance = new BigDecimal("13");
        BigDecimal wider = new BigDecimal("20"), lot = new BigDecimal("0.1");
        BigDecimal reduced = RrOrder.sizeAtOrBelowStopRisk(size, distance, wider, lot, lot);
        check(reduced.compareTo(new BigDecimal("1.1")) == 0, "amendment rounded fractional lots incorrectly");
        check(reduced.multiply(wider).compareTo(size.multiply(distance)) <= 0, "amendment increased total stop risk");
        check(RrOrder.sizeAtOrBelowStopRisk(size, distance, BigDecimal.ONE, lot, lot).compareTo(size) == 0,
                "amendment increased size after a closer price");
        expectIllegal(() -> RrOrder.sizeAtOrBelowStopRisk(size, distance, wider, lot, new BigDecimal("1.2")));
    }
    private static void check(boolean condition,String message) { if(!condition)throw new AssertionError(message); }
    private static void expectIllegal(Runnable action) { try { action.run(); } catch(IllegalArgumentException expected) { return; } throw new AssertionError("expected sizing rejection"); }
}
