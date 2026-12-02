package com.qqokx.rr;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

final class RrOrder {
    static String signature(String timestamp, String method, String path, String body, String secret) throws Exception {
        Mac hmac = Mac.getInstance("HmacSHA256");
        hmac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        return Base64.getEncoder().encodeToString(hmac.doFinal((timestamp + method + path + body).getBytes(StandardCharsets.UTF_8)));
    }

    static BigDecimal contracts(BigDecimal risk, BigDecimal distance, BigDecimal ct, BigDecimal mult,
                                BigDecimal lot, BigDecimal min, BigDecimal max) {
        if (risk.signum() <= 0 || distance.signum() <= 0 || ct.signum() <= 0 || mult.signum() <= 0
                || lot.signum() <= 0 || min.signum() <= 0 || max.signum() <= 0) {
            throw new IllegalArgumentException("风险金额或合约规格无效");
        }
        BigDecimal lotRisk = distance.multiply(ct).multiply(mult).multiply(lot);
        BigDecimal size = risk.divide(lotRisk, 0, RoundingMode.DOWN).multiply(lot);
        if (size.compareTo(min) < 0) throw new IllegalArgumentException("按风险预算计算的张数低于最小委托量");
        if (size.compareTo(max) > 0) throw new IllegalArgumentException("委托量超过本合约单笔上限");
        return size;
    }

    static BigDecimal sizeAtOrBelowStopRisk(BigDecimal oldSize, BigDecimal oldDistance,
                                           BigDecimal newDistance, BigDecimal lot, BigDecimal minimum) {
        if (oldSize.signum() <= 0 || oldDistance.signum() <= 0 || newDistance.signum() <= 0
                || lot.signum() <= 0 || minimum.signum() <= 0) {
            throw new IllegalArgumentException("原委托数量、止损距离或合约规格无效");
        }
        BigDecimal risk = oldSize.multiply(oldDistance);
        BigDecimal lotRisk = oldDistance.max(newDistance).multiply(lot);
        BigDecimal size = risk.divide(lotRisk, 0, RoundingMode.DOWN).multiply(lot);
        if (size.compareTo(minimum) < 0) throw new IllegalArgumentException("维持原止损风险后低于最小委托量");
        return size;
    }

    static JSONObject payload(JSONObject preview, String clientId) throws JSONException {
        JSONObject order = new JSONObject();
        for (String key : new String[]{"instId","tdMode","posSide","side","px","sz"}) order.put(key, preview.getString(key));
        JSONObject exits = new JSONObject();
        for (String prefix : new String[]{"sl","tp"}) {
            exits.put(prefix + "TriggerPx", preview.getString(prefix + "TriggerPx"));
            exits.put(prefix + "TriggerPxType", "last");
            exits.put(prefix + "OrdPx", "-1");
        }
        return order.put("ordType", "limit").put("clOrdId", clientId).put("attachAlgoOrds", new JSONArray().put(exits));
    }

    private RrOrder() {}
}
