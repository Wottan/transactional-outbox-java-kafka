package io.github.wottan.outbox.order.web;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.wottan.outbox.order.Order;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class OrderRequestTest {

    @Test
    void acceptsContractBoundariesAndOnlyExactIntegerQuantities() {
        assertEquals(List.of(new Order.Item("A_B-1", 1), new Order.Item("B", 1000)),
                OrderRequest.items("""
                        {"items":[{"sku":"A_B-1","quantity":1},{"sku":"B","quantity":1000.0}]}
                        """));
        var items = java.util.stream.IntStream.range(0, 21)
                .mapToObj(i -> "{\"sku\":\"SKU-" + i + "\",\"quantity\":1}").toList();
        assertEquals(20, OrderRequest.items("{\"items\":[" + String.join(",", items.subList(0, 20)) + "]}").size());
        assertThrows(IllegalArgumentException.class,
                () -> OrderRequest.items("{\"items\":[" + String.join(",", items) + "]}"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "", "null", "[]", "{}", "{\"items\":[]}", "{\"items\":[null]}",
        "{\"items\":[{\"sku\":\"lowercase\",\"quantity\":1}]}",
        "{\"items\":[{\"sku\":\"A\",\"quantity\":0}]}",
        "{\"items\":[{\"sku\":\"A\",\"quantity\":1001}]}",
        "{\"items\":[{\"sku\":\"A\",\"quantity\":\"2\"}]}",
        "{\"items\":[{\"sku\":\"A\",\"quantity\":1.000000000000000001}]}",
        "{\"items\":[{\"sku\":\"A\",\"quantity\":1,\"quantity\":1}]}",
        "{\"items\":[{\"sku\":\"A\",\"quantity\":1},{\"sku\":\"A\",\"quantity\":2}]}",
        "{\"items\":[{\"sku\":\"A\",\"quantity\":1,\"extra\":0}]}",
        "{\"items\":[{\"sku\":\"A\",\"quantity\":1}],\"extra\":0}",
        "{\"items\":[{\"sku\":\"A\",\"quantity\":1}]} true"
    })
    void rejectsInvalidJsonAndInvalidOrderData(String body) {
        assertThrows(IllegalArgumentException.class, () -> OrderRequest.items(body));
    }

    @Test
    void requiresCanonicalUuidText() {
        String valid = "123e4567-e89b-42d3-a456-426614174002";
        assertEquals(UUID.fromString(valid), OrderRequest.uuid(valid));
        assertThrows(IllegalArgumentException.class, () -> OrderRequest.uuid("1-2-3-4-5"));
        assertThrows(IllegalArgumentException.class, () -> OrderRequest.uuid("123E4567-e89b-42d3-a456-426614174002"));
    }
}
