package io.github.wottan.outbox.order;

import java.util.List;
import java.util.UUID;

public record Order(UUID orderId, String status, String createdAt, UUID correlationId, List<Item> items) {

    public record Item(String sku, int quantity) {}
}
