package io.github.wottan.outbox.order;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.regex.Pattern;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

final class OutboxEnvelope {

    private static final Pattern SKU = Pattern.compile("[A-Z0-9][A-Z0-9_-]{0,31}");
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .build();

    private OutboxEnvelope() {}

    static boolean valid(OutboxStore.Claim claim) {
        try {
            byte[] payload = claim.envelope();
            if (payload == null || payload.length == 0 || payload.length > 65_536) {
                return false;
            }
            String text = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(payload)).toString();
            JsonNode event = JSON.readTree(text);
            if (event == null || !event.isObject() || event.size() != 7) {
                return false;
            }
            JsonNode version = event.path("eventVersion");
            String occurredAt = event.path("occurredAt").asText("");
            JsonNode body = event.path("payload");
            return claim.eventId().toString().equals(event.path("eventId").asText(""))
                    && "OrderCreated".equals(event.path("eventType").asText(""))
                    && version.isNumber() && version.decimalValue().compareTo(BigDecimal.ONE) == 0
                    && claim.aggregateId().toString().equals(event.path("aggregateId").asText(""))
                    && claim.correlationId().toString().equals(event.path("correlationId").asText(""))
                    && occurredAt.endsWith("Z") && Instant.parse(occurredAt).equals(claim.occurredAt().toInstant())
                    && body.isObject() && body.size() == 1 && validItems(body.path("items"));
        } catch (JacksonException | CharacterCodingException | DateTimeParseException | ArithmeticException invalid) {
            return false;
        }
    }

    private static boolean validItems(JsonNode items) {
        if (!items.isArray() || items.isEmpty() || items.size() > 20) {
            return false;
        }
        String previous = "";
        for (JsonNode item : items) {
            String sku = item.path("sku").asText("");
            JsonNode quantity = item.path("quantity");
            if (!item.isObject() || item.size() != 2 || !item.path("sku").isString() || !SKU.matcher(sku).matches()
                    || previous.compareTo(sku) >= 0 || !quantity.isNumber()) {
                return false;
            }
            int units = quantity.decimalValue().intValueExact();
            if (units < 1 || units > 1000) {
                return false;
            }
            previous = sku;
        }
        return true;
    }
}
