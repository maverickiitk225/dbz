package cdc;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Structured row-level change derived from decoded pgoutput DML.
 */
public record ChangeEvent(
        Operation operation,
        String schema,
        String table,
        int transactionId,
        Map<String, Object> before,
        Map<String, Object> after
) {
    public enum Operation {
        READ,
        INSERT,
        UPDATE,
        DELETE
    }

    public String toJson() {
        StringBuilder json = new StringBuilder();
        json.append("{\n");
        json.append("  \"operation\": \"").append(operation).append("\",\n");
        json.append("  \"schema\": \"").append(escape(schema)).append("\",\n");
        json.append("  \"table\": \"").append(escape(table)).append("\",\n");
        json.append("  \"transactionId\": ").append(transactionId).append(",\n");
        json.append("  \"before\": ").append(mapToJson(before)).append(",\n");
        json.append("  \"after\": ").append(mapToJson(after)).append("\n");
        json.append("}");
        return json.toString();
    }

    private static String mapToJson(Map<String, Object> map) {
        if (map == null) {
            return "null";
        }
        StringBuilder json = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<String, Object> entry : map.entrySet()) {
            if (!first) {
                json.append(", ");
            }
            first = false;
            json.append("\"").append(escape(entry.getKey())).append("\": ");
            json.append(valueToJson(entry.getValue()));
        }
        json.append("}");
        return json.toString();
    }

    static String valueToJson(Object value) {
        if (value == null) {
            return "null";
        }
        if (value instanceof Number || value instanceof Boolean) {
            return value.toString();
        }
        return "\"" + escape(String.valueOf(value)) + "\"";
    }

    static String escape(String value) {
        return value
                .replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\r", "\\r")
                .replace("\t", "\\t");
    }

    public static Map<String, Object> orderedMap() {
        return new LinkedHashMap<>();
    }
}
