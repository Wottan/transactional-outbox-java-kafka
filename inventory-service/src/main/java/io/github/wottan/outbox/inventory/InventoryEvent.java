package io.github.wottan.outbox.inventory;

import static io.github.wottan.outbox.inventory.InventoryFailure.Code.INVALID_EVENT;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

record InventoryEvent(UUID eventId, UUID aggregateId, UUID correlationId, List<Item> items, String envelope) {

    static final String TOPIC = "orders.created.v1";
    private static final Pattern SKU = Pattern.compile("[A-Z0-9][A-Z0-9_-]{0,31}");
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .build();

    static InventoryEvent parse(ConsumerRecord<byte[], byte[]> record) {
        byte[] value = record.value();
        if (!TOPIC.equals(record.topic()) || value == null || value.length == 0 || value.length > 65_536) {
            throw invalid();
        }
        try {
            String envelope = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(value)).toString();
            JsonNode event = JSON.readTree(envelope);
            if (event == null || !event.isObject() || event.size() != 7
                    || !"OrderCreated".equals(text(event.path("eventType")))) {
                throw invalid();
            }
            JsonNode version = event.path("eventVersion");
            String occurredAt = text(event.path("occurredAt"));
            if (!version.isNumber() || version.decimalValue().compareTo(BigDecimal.ONE) != 0
                    || !occurredAt.endsWith("Z")) {
                throw invalid();
            }
            Instant.parse(occurredAt);
            UUID aggregateId = uuid(event.path("aggregateId"));
            if (!Arrays.equals(record.key(), aggregateId.toString().getBytes(StandardCharsets.US_ASCII))) {
                throw invalid();
            }
            JsonNode payload = event.path("payload");
            if (!payload.isObject() || payload.size() != 1) {
                throw invalid();
            }
            return new InventoryEvent(uuid(event.path("eventId")), aggregateId, uuid(event.path("correlationId")),
                    items(payload.path("items")), envelope);
        } catch (JacksonException | CharacterCodingException | DateTimeParseException
                 | IllegalArgumentException | ArithmeticException failure) {
            throw invalid();
        }
    }

    private static List<Item> items(JsonNode items) {
        if (!items.isArray() || items.isEmpty() || items.size() > 20) {
            throw invalid();
        }
        List<Item> result = new ArrayList<>();
        String previous = "";
        for (JsonNode item : items) {
            String sku = text(item.path("sku"));
            JsonNode quantity = item.path("quantity");
            if (!item.isObject() || item.size() != 2 || !SKU.matcher(sku).matches()
                    || sku.compareTo(previous) <= 0 || !quantity.isNumber()) {
                throw invalid();
            }
            int units = quantity.decimalValue().intValueExact();
            if (units < 1 || units > 1000) {
                throw invalid();
            }
            result.add(new Item(sku, units));
            previous = sku;
        }
        return List.copyOf(result);
    }

    private static UUID uuid(JsonNode value) {
        String text = text(value);
        UUID uuid = UUID.fromString(text);
        if (!uuid.toString().equals(text)) {
            throw invalid();
        }
        return uuid;
    }

    private static String text(JsonNode value) {
        if (!value.isString()) {
            throw invalid();
        }
        return value.asString();
    }

    private static InventoryFailure invalid() {
        return new InventoryFailure(INVALID_EVENT);
    }

    record Item(String sku, int quantity) {}
}
