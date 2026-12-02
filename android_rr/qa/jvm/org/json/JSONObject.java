package org.json;

import java.util.LinkedHashMap;
import java.util.Map;

public final class JSONObject {
    private final Map<String,Object> values = new LinkedHashMap<>();
    public JSONObject put(String key, Object value) { values.put(key, value); return this; }
    public String getString(String key) throws JSONException {
        Object value = values.get(key);
        if (value instanceof String text) return text;
        throw new JSONException("missing string: " + key);
    }
    public JSONArray getJSONArray(String key) throws JSONException {
        Object value = values.get(key);
        if (value instanceof JSONArray array) return array;
        throw new JSONException("missing array: " + key);
    }
    @Override public String toString() { return JsonWriter.write(values); }
}
