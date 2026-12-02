package org.json;

import java.util.Map;

final class JsonWriter {
    static String write(Object value) {
        if (value instanceof String text) return quote(text);
        if (value instanceof JSONObject || value instanceof JSONArray) return value.toString();
        if (value instanceof Map<?,?> map) {
            StringBuilder out = new StringBuilder("{");
            for (Map.Entry<?,?> entry : map.entrySet()) {
                if (out.length() > 1) out.append(',');
                out.append(quote(String.valueOf(entry.getKey()))).append(':').append(write(entry.getValue()));
            }
            return out.append('}').toString();
        }
        if (value instanceof Iterable<?> values) {
            StringBuilder out = new StringBuilder("[");
            for (Object item : values) { if (out.length() > 1) out.append(','); out.append(write(item)); }
            return out.append(']').toString();
        }
        if (value == null) return "null";
        return String.valueOf(value);
    }
    static String quote(String text) {
        return "\"" + text.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", "\\n").replace("\r", "\\r") + "\"";
    }
    private JsonWriter() {}
}
