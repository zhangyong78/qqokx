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
        triggerPayloadCarriesItsProtectionReference();
        classifiesLimitAndBreakoutForBothSides();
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
    private static void triggerPayloadCarriesItsProtectionReference() throws Exception {
        String clientId="RR0123456789012345678901234567";
        JSONObject preview=new JSONObject().put("instId","BTC-USDT-SWAP").put("tdMode","cross")
                .put("posSide","net").put("side","buy").put("ordType","trigger")
                .put("entryPx","60000")
                .put("sz","0.01").put("slTriggerPx","59000").put("tpTriggerPx","62000");
        JSONObject payload=RrOrder.payload(preview,clientId);
        check(clientId.equals(payload.getString("algoClOrdId")),"trigger ID mismatch");
        check("-1".equals(payload.getString("orderPx")),"market child order missing");
        check("60000".equals(payload.getString("triggerPx")),"trigger price mismatch");
        JSONArray exits=payload.getJSONArray("attachAlgoOrds");
        check(exits.length()==1,"expected one attached algo group");
        JSONObject exit=exits.getJSONObject(0);
        check(("SL"+clientId).equals(exit.getString("attachAlgoClOrdId")),"protection ID mismatch");
        check("last".equals(exit.getString("slTriggerPxType"))&&"-1".equals(exit.getString("slOrdPx")),"SL payload mismatch");
        check("last".equals(exit.getString("tpTriggerPxType"))&&"-1".equals(exit.getString("tpOrdPx")),"TP payload mismatch");
    }
    private static void classifiesLimitAndBreakoutForBothSides() throws Exception {
        BigDecimal below=new BigDecimal("59000"),last=new BigDecimal("60000"),above=new BigDecimal("61000");
        check("limit".equals(RrOrder.entryType("buy",below,last)),"buy below last must be limit");
        check("trigger".equals(RrOrder.entryType("buy",above,last)),"buy above last must trigger");
        check("limit".equals(RrOrder.entryType("sell",above,last)),"sell above last must be limit");
        check("trigger".equals(RrOrder.entryType("sell",below,last)),"sell below last must trigger");
        expectIllegal(() -> RrOrder.entryType("buy",last,last));
        check("/api/v5/trade/order-algo".equals(RrOrder.submitPath("trigger")),"wrong trigger endpoint");
        check("/api/v5/trade/order".equals(RrOrder.submitPath("limit")),"wrong limit endpoint");
        JSONObject preview=new JSONObject().put("instId","BTC-USDT-SWAP").put("tdMode","cross")
                .put("posSide","net").put("side","sell").put("ordType","limit").put("entryPx","61000")
                .put("sz","0.01").put("slTriggerPx","62000").put("tpTriggerPx","");
        JSONObject order=RrOrder.payload(preview,"RRfixture");
        check("61000".equals(order.getString("px"))&&"RRfixture".equals(order.getString("clOrdId")),"bad limit payload");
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
