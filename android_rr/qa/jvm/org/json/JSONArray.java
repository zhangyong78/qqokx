package org.json;

import java.util.ArrayList;
import java.util.List;

public final class JSONArray {
    private final List<Object> values = new ArrayList<>();
    public JSONArray put(Object value) { values.add(value); return this; }
    public int length() { return values.size(); }
    public JSONObject getJSONObject(int index) throws JSONException {
        Object value = values.get(index);
        if (value instanceof JSONObject object) return object;
        throw new JSONException("not an object at " + index);
    }
    @Override public String toString() { return JsonWriter.write(values); }
}
