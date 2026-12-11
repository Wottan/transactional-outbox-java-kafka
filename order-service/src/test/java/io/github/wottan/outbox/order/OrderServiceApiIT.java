package io.github.wottan.outbox.order;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class OrderServiceApiIT {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final String CORRELATION = "X-Correlation-Id";
    private static final String VALID = """
            {"items":[{"sku":"LAB-Z","quantity":2},{"sku":"LAB-A","quantity":1}]}""";

    @Test
    void enforcesTheHttpContractAndCommitsOrRollsBackAllRowsWithoutKafka() throws Exception {
        OrderServiceBootstrapIT.withDatabase((url, runtimePassword, migratorPassword, adminPassword) -> {
            try (var context = OrderServiceBootstrapIT.start(url, runtimePassword, migratorPassword);
                    var http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                            .connectTimeout(Duration.ofSeconds(5)).build();
                    var db = DriverManager.getConnection(url, "postgres", adminPassword)) {
                int port = ((WebServerApplicationContext) context).getWebServer().getPort();
                URI orders = URI.create("http://127.0.0.1:" + port + "/api/v1/orders");
                verifyRejectedRequests(http, orders);
                assertCounts(db, 0, 0, 0);

                String correlationId = UUID.randomUUID().toString();
                var created = send(http, request(orders).header("Content-Type", "application/json; charset=UTF-8")
                        .header(CORRELATION, correlationId).POST(HttpRequest.BodyPublishers.ofString(VALID)));
                assertEquals(201, created.statusCode(), created::body);
                JsonNode order = JSON.readTree(created.body());
                String id = order.get("orderId").asString();
                assertEquals("CREATED", order.get("status").asString());
                assertEquals(correlationId, order.get("correlationId").asString());
                assertEquals("LAB-A", order.get("items").get(0).get("sku").asString());
                assertEquals("LAB-Z", order.get("items").get(1).get("sku").asString());
                String location = created.headers().firstValue("Location").orElseThrow();
                assertEquals("/api/v1/orders/" + id, location);
                assertEquals(correlationId, created.headers().firstValue(CORRELATION).orElseThrow());
                var fetched = send(http, request(orders.resolve(location)).GET());
                assertEquals(200, fetched.statusCode());
                assertEquals(order, JSON.readTree(fetched.body()));
                assertEquals(correlationId, fetched.headers().firstValue(CORRELATION).orElseThrow());
                assertCounts(db, 1, 2, 1);
                assertOutbox(db, order);

                installDeferredFailure(db);
                var rejected = send(http, request(orders).header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(VALID)));
                assertProblem(rejected, 500, "ORDER_PERSISTENCE_FAILED");
                String rejectedCorrelation = rejected.headers().firstValue(CORRELATION).orElseThrow();
                assertEquals(rejectedCorrelation, UUID.fromString(rejectedCorrelation).toString());
                try (var observer = DriverManager.getConnection(url, "postgres", adminPassword);
                        var statement = observer.createStatement();
                        var witness = statement.executeQuery("SELECT is_called FROM orders_app.test_precommit_witness")) {
                    assertTrue(witness.next());
                    assertTrue(witness.getBoolean(1), "Deferred fixture saw the order, items and event before rejecting commit");
                    assertCounts(observer, 1, 2, 1);
                }
            }
        });
    }

    private static void verifyRejectedRequests(HttpClient http, URI orders) throws Exception {
        assertProblem(send(http, request(orders).header("Origin", "http://lab.invalid").GET()),
                403, "UNTRUSTED_REQUEST");
        assertProblem(send(http, request(orders.resolve("orders/not-a-uuid")).GET()), 400, "INVALID_REQUEST");
        assertProblem(send(http, request(orders.resolve("orders/" + UUID.randomUUID())).GET()),
                404, "ORDER_NOT_FOUND");
        assertProblem(send(http, request(orders).header("Content-Type", "text/plain")
                .POST(HttpRequest.BodyPublishers.ofString(VALID))), 415, "UNSUPPORTED_MEDIA_TYPE");
        assertProblem(send(http, request(orders).header("Content-Type", "application/json").header(CORRELATION, "invalid")
                .POST(HttpRequest.BodyPublishers.ofString(VALID))), 400, "INVALID_REQUEST");
        assertProblem(send(http, request(orders).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"items\":[{\"sku\":\"A\",\"quantity\":1,\"quantity\":2}]}"))),
                400, "INVALID_REQUEST");
        byte[] oversized = (VALID + " ".repeat(16385 - VALID.length())).getBytes(StandardCharsets.UTF_8);
        assertProblem(send(http, request(orders).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(oversized))), 413, "REQUEST_TOO_LARGE");
        var chunked = HttpRequest.BodyPublishers.ofInputStream(() -> new ByteArrayInputStream(oversized));
        assertEquals(-1, chunked.contentLength());
        assertProblem(send(http, request(orders).header("Content-Type", "application/json").POST(chunked)),
                413, "REQUEST_TOO_LARGE");
    }

    private static void assertOutbox(Connection db, JsonNode order) throws Exception {
        try (var statement = db.createStatement();
                var row = statement.executeQuery("""
                        SELECT event_id, aggregate_id, correlation_id, event_type, event_version, occurred_at,
                               envelope, status, attempt_count, next_attempt_at
                        FROM orders_app.outbox_events
                        """)) {
            assertTrue(row.next());
            JsonNode envelope = JSON.readTree(row.getBytes("envelope"));
            assertEquals(7, envelope.size());
            assertEquals(row.getString("event_id"), envelope.get("eventId").asString());
            assertEquals(order.get("orderId").asString(), row.getString("aggregate_id"));
            assertEquals(order.get("orderId"), envelope.get("aggregateId"));
            assertNotEquals(order.get("orderId"), envelope.get("eventId"));
            assertEquals(order.get("correlationId").asString(), row.getString("correlation_id"));
            assertEquals(order.get("correlationId"), envelope.get("correlationId"));
            assertEquals("OrderCreated", row.getString("event_type"));
            assertEquals("OrderCreated", envelope.get("eventType").asString());
            assertEquals(1, row.getInt("event_version"));
            assertEquals(1, envelope.get("eventVersion").asInt());
            assertEquals(order.get("createdAt"), envelope.get("occurredAt"));
            assertEquals(order.get("createdAt").asString(),
                    row.getObject("occurred_at", OffsetDateTime.class).toInstant().toString());
            assertEquals(order.get("items"), envelope.get("payload").get("items"));
            assertEquals("PENDING", row.getString("status"));
            assertEquals(0, row.getInt("attempt_count"));
            assertEquals(row.getObject("occurred_at"), row.getObject("next_attempt_at"));
        }
    }

    private static void installDeferredFailure(Connection db) throws Exception {
        try (var statement = db.createStatement()) {
            statement.execute("CREATE SEQUENCE orders_app.test_precommit_witness");
            statement.execute("""
                    CREATE FUNCTION orders_app.test_reject_outbox() RETURNS trigger
                    LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
                    BEGIN
                        IF EXISTS (SELECT 1 FROM orders_app.orders WHERE order_id = NEW.aggregate_id)
                           AND (SELECT count(*) FROM orders_app.order_items WHERE order_id = NEW.aggregate_id) = 2
                           AND EXISTS (SELECT 1 FROM orders_app.outbox_events WHERE event_id = NEW.event_id) THEN
                            PERFORM nextval('orders_app.test_precommit_witness');
                        END IF;
                        RAISE EXCEPTION USING ERRCODE = '23514', MESSAGE = 'test-only deferred rejection';
                    END;
                    $$
                    """);
            statement.execute("""
                    CREATE CONSTRAINT TRIGGER test_reject_outbox AFTER INSERT ON orders_app.outbox_events
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION orders_app.test_reject_outbox()
                    """);
        }
    }

    private static void assertCounts(Connection db, int orders, int items, int outbox) throws Exception {
        try (var statement = db.createStatement();
                var counts = statement.executeQuery("""
                        SELECT (SELECT count(*) FROM orders_app.orders),
                               (SELECT count(*) FROM orders_app.order_items),
                               (SELECT count(*) FROM orders_app.outbox_events)
                        """)) {
            assertTrue(counts.next());
            assertEquals(orders, counts.getInt(1));
            assertEquals(items, counts.getInt(2));
            assertEquals(outbox, counts.getInt(3));
        }
    }

    private static HttpRequest.Builder request(URI uri) {
        return HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(8));
    }

    private static HttpResponse<String> send(HttpClient http, HttpRequest.Builder request) throws Exception {
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static void assertProblem(HttpResponse<String> response, int status, String code) {
        assertEquals(status, response.statusCode(), response::body);
        assertTrue(response.headers().firstValue("Content-Type").orElseThrow().startsWith("application/problem+json"));
        JsonNode problem = JSON.readTree(response.body());
        assertEquals(4, problem.size());
        assertEquals("about:blank", problem.get("type").asString());
        assertEquals(status, problem.get("status").asInt());
        assertEquals(code, problem.get("code").asString());
    }
}
