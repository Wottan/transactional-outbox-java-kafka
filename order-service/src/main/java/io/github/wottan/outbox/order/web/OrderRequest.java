package io.github.wottan.outbox.order.web;

import io.github.wottan.outbox.order.Order;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

final class OrderRequest {

    private static final Pattern SKU = Pattern.compile("[A-Z0-9][A-Z0-9_-]{0,31}");
    private static final Pattern UUID_TEXT = Pattern.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .build();

    private OrderRequest() {}

    static UUID uuid(String text) {
        if (!UUID_TEXT.matcher(text).matches()) {
            throw invalid();
        }
        return UUID.fromString(text);
    }

    static List<Order.Item> items(String body) {
        try {
            JsonNode root = JSON.readTree(body);
            JsonNode items = root == null ? null : root.get("items");
            if (items == null || root.size() != 1 || !items.isArray() || items.isEmpty() || items.size() > 20) {
                throw invalid();
            }
            var result = new ArrayList<Order.Item>();
            var skus = new HashSet<String>();
            for (JsonNode item : items) {
                JsonNode sku = item.get("sku");
                JsonNode quantity = item.get("quantity");
                if (item.size() != 2 || sku == null || !sku.isString() || !SKU.matcher(sku.asString()).matches()
                        || !skus.add(sku.asString()) || quantity == null || !quantity.isNumber()) {
                    throw invalid();
                }
                int units = quantity.decimalValue().intValueExact();
                if (units < 1 || units > 1000) {
                    throw invalid();
                }
                result.add(new Order.Item(sku.asString(), units));
            }
            return List.copyOf(result);
        } catch (JacksonException | ArithmeticException failure) {
            throw invalid();
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid order request");
    }
}
