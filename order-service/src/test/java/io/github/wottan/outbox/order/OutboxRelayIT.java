package io.github.wottan.outbox.order;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

class OutboxRelayIT {

    private static final Duration LEASE = Duration.ofSeconds(45);

    @Test
    void skipsALockedEventFencesAnExpiredOwnerAndPersistsARealKafkaAck() throws Exception {
        DockerImageName image = DockerImageName.parse(System.getProperty("pub004.kafka.test-image",
                "apache/kafka@sha256:8f325fc00143fed78eabe00b033a86747078bb06edc21345d06651f77ae44f30"))
                .asCompatibleSubstituteFor("apache/kafka");
        try (KafkaContainer kafka = new KafkaContainer(image)) {
            kafka.start();
            String bootstrap = kafka.getBootstrapServers();
            try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
                admin.createTopics(List.of(new NewTopic(OutboxRelay.TOPIC, 3, (short) 1)))
                        .all().get(15, TimeUnit.SECONDS);
            }
            OrderServiceBootstrapIT.withDatabase((url, runtimePassword, migratorPassword, adminPassword) -> {
                try (var context = new SpringApplicationBuilder(OrderServiceApplication.class).run(
                        "--server.port=0", "--orders.outbox.enabled=false",
                        "--spring.datasource.url=" + url, "--spring.datasource.password=" + runtimePassword,
                        "--spring.flyway.url=" + url, "--spring.flyway.password=" + migratorPassword,
                        "--spring.kafka.bootstrap-servers=" + bootstrap);
                        var connection = DriverManager.getConnection(url, "postgres", adminPassword)) {
                    var orders = context.getBean(OrderService.class);
                    var store = context.getBean(OutboxStore.class);
                    Order older = orders.create(List.of(new Order.Item("LAB-A", 1)), UUID.randomUUID());
                    Order newer = orders.create(List.of(new Order.Item("LAB-B", 2)), UUID.randomUUID());

                    // Hold a real row lock on the oldest eligible event while another connection claims.
                    OutboxStore.Claim stale;
                    try (var locker = DriverManager.getConnection(url, "postgres", adminPassword)) {
                        locker.setAutoCommit(false);
                        try (var sql = locker.prepareStatement("""
                                SELECT event_id FROM orders_app.outbox_events WHERE aggregate_id = ? FOR UPDATE
                                """)) {
                            sql.setObject(1, older.orderId());
                            try (var locked = sql.executeQuery()) {
                                assertTrue(locked.next());
                                stale = store.claim(LEASE).orElseThrow();
                                assertEquals(newer.orderId(), stale.aggregateId());
                            }
                        } finally {
                            locker.rollback();
                        }
                    }

                    OutboxStore.Claim first = store.claim(LEASE).orElseThrow();
                    assertEquals(older.orderId(), first.aggregateId());
                    assertTrue(store.claim(LEASE).isEmpty());
                    expire(connection, stale);
                    OutboxStore.Claim reclaimed = store.claim(LEASE).orElseThrow();
                    assertEquals(stale.eventId(), reclaimed.eventId());
                    assertArrayEquals(stale.envelope(), reclaimed.envelope());
                    assertNotEquals(stale.token(), reclaimed.token());
                    assertEquals(2, reclaimed.attempt());
                    assertFalse(store.published(stale, new RecordMetadata(
                            new TopicPartition(OutboxRelay.TOPIC, 0), 0, 0, 0, 0, 0)));
                    assertFalse(store.block(stale, "STALE"));
                    assertFalse(store.retry(stale, Duration.ZERO, "STALE"));
                    assertTrue(store.retry(reclaimed, Duration.ofSeconds(30), "TEST_RETRY"));
                    assertTrue(store.claim(LEASE).isEmpty(), "Backoff must prevent an immediate claim");
                    makeRetryDue(connection, reclaimed);

                    @SuppressWarnings("unchecked")
                    KafkaTemplate<Object, Object> template = (KafkaTemplate<Object, Object>) context.getBean(KafkaTemplate.class);
                    var sender = OutboxConfiguration.sender(template);
                    var relay = new OutboxRelay(store, record -> {
                        assertFalse(TransactionSynchronizationManager.isActualTransactionActive());
                        assertEquals(newer.orderId().toString(), record.key());
                        assertArrayEquals(reclaimed.envelope(), record.value());
                        return sender.send(record);
                    }, LEASE, Duration.ofSeconds(17), 0);
                    relay.pollOnce();
                    assertPublished(connection, bootstrap, reclaimed);
                }
            });
        }
    }

    @Test
    void ackBeforeOutboxFinalizationFailureCausesVisibleDuplicatePublication() throws Exception {
        DockerImageName image = DockerImageName.parse(System.getProperty("pub004.kafka.test-image",
                "apache/kafka@sha256:8f325fc00143fed78eabe00b033a86747078bb06edc21345d06651f77ae44f30"))
                .asCompatibleSubstituteFor("apache/kafka");
        try (KafkaContainer kafka = new KafkaContainer(image)) {
            kafka.start();
            String bootstrap = kafka.getBootstrapServers();
            try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
                admin.createTopics(List.of(new NewTopic(OutboxRelay.TOPIC, 3, (short) 1)))
                        .all().get(15, TimeUnit.SECONDS);
            }
            OrderServiceBootstrapIT.withDatabase((url, runtimePassword, migratorPassword, adminPassword) -> {
                try (var context = new SpringApplicationBuilder(OrderServiceApplication.class).run(
                        "--server.port=0", "--orders.outbox.enabled=false",
                        "--spring.datasource.url=" + url, "--spring.datasource.password=" + runtimePassword,
                        "--spring.flyway.url=" + url, "--spring.flyway.password=" + migratorPassword,
                        "--spring.kafka.bootstrap-servers=" + bootstrap);
                        var db = DriverManager.getConnection(url, "postgres", adminPassword)) {
                    Order order = context.getBean(OrderService.class)
                            .create(List.of(new Order.Item("LAB-A", 2)), UUID.randomUUID());
                    try (var sql = db.createStatement()) {
                        sql.execute("""
                                CREATE FUNCTION orders_app.test_fail_outbox_finalize() RETURNS trigger
                                LANGUAGE plpgsql SET search_path = pg_catalog AS $$
                                BEGIN
                                    IF OLD.status = 'IN_FLIGHT' AND NEW.status = 'PUBLISHED' THEN
                                        RAISE EXCEPTION USING ERRCODE = '23514', MESSAGE = 'test-only post-ACK failure';
                                    END IF;
                                    RETURN NEW;
                                END;
                                $$
                                """);
                        sql.execute("""
                                CREATE TRIGGER test_fail_outbox_finalize
                                BEFORE UPDATE ON orders_app.outbox_events FOR EACH ROW
                                EXECUTE FUNCTION orders_app.test_fail_outbox_finalize()
                                """);
                    }
                    @SuppressWarnings("unchecked")
                    KafkaTemplate<Object, Object> template = (KafkaTemplate<Object, Object>) context.getBean(KafkaTemplate.class);
                    var kafkaSender = OutboxConfiguration.sender(template);
                    var acknowledgements = new ArrayList<RecordMetadata>();
                    OutboxRelay relay = new OutboxRelay(context.getBean(OutboxStore.class), record ->
                            kafkaSender.send(record).thenApply(metadata -> {
                                acknowledgements.add(metadata);
                                return metadata;
                            }), Duration.ofSeconds(45), Duration.ofSeconds(17), 0);

                    relay.pollOnce();
                    assertEquals(1, acknowledgements.size(), "the first broker ACK must precede DB finalization");
                    assertOutboxState(db, order.orderId(), "IN_FLIGHT", 1, null);
                    try (var sql = db.createStatement()) {
                        sql.execute("DROP TRIGGER test_fail_outbox_finalize ON orders_app.outbox_events");
                        sql.execute("DROP FUNCTION orders_app.test_fail_outbox_finalize()");
                        sql.execute("UPDATE orders_app.outbox_events SET lease_until = statement_timestamp() - interval '1 second'");
                    }

                    relay.pollOnce();
                    assertEquals(2, acknowledgements.size());
                    assertEquals(acknowledgements.get(0).partition(), acknowledgements.get(1).partition());
                    assertEquals(acknowledgements.get(0).offset() + 1, acknowledgements.get(1).offset());
                    assertOutboxState(db, order.orderId(), "PUBLISHED", 2, acknowledgements.get(1).offset());
                    assertDuplicateRecords(bootstrap, acknowledgements, order.orderId());
                }
            });
        }
    }

    private static void assertOutboxState(
            Connection db, UUID aggregateId, String expectedStatus, int attempts, Long expectedOffset) throws Exception {
        try (var sql = db.prepareStatement("""
                SELECT status, attempt_count, published_offset FROM orders_app.outbox_events WHERE aggregate_id = ?
                """)) {
            sql.setObject(1, aggregateId);
            try (var row = sql.executeQuery()) {
                assertTrue(row.next());
                assertEquals(expectedStatus, row.getString("status"));
                assertEquals(attempts, row.getInt("attempt_count"));
                if (expectedOffset == null) {
                    assertTrue(row.getObject("published_offset") == null);
                } else {
                    assertEquals(expectedOffset.longValue(), row.getLong("published_offset"));
                }
            }
        }
    }

    private static void assertDuplicateRecords(String bootstrap, List<RecordMetadata> acknowledgements, UUID orderId)
            throws Exception {
        TopicPartition partition = new TopicPartition(OutboxRelay.TOPIC, acknowledgements.get(0).partition());
        try (var consumer = new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrap,
                "enable.auto.commit", false), new StringDeserializer(), new ByteArrayDeserializer())) {
            consumer.assign(List.of(partition));
            consumer.seek(partition, acknowledgements.get(0).offset());
            var records = new ArrayList<org.apache.kafka.clients.consumer.ConsumerRecord<String, byte[]>>();
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (records.size() < 2 && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(200)).forEach(records::add);
            }
            assertEquals(2, records.size());
            assertEquals(acknowledgements.get(0).offset(), records.get(0).offset());
            assertEquals(acknowledgements.get(1).offset(), records.get(1).offset());
            assertEquals(orderId.toString(), records.get(0).key());
            assertEquals(records.get(0).key(), records.get(1).key());
            assertArrayEquals(records.get(0).value(), records.get(1).value());
        }
    }

    private static void expire(Connection db, OutboxStore.Claim claim) throws Exception {
        try (var sql = db.prepareStatement("""
                UPDATE orders_app.outbox_events SET lease_until = statement_timestamp() - interval '1 second'
                WHERE event_id = ? AND claim_token = ?
                """)) {
            sql.setObject(1, claim.eventId());
            sql.setObject(2, claim.token());
            assertEquals(1, sql.executeUpdate());
        }
    }

    private static void makeRetryDue(Connection db, OutboxStore.Claim claim) throws Exception {
        try (var sql = db.prepareStatement("""
                UPDATE orders_app.outbox_events SET next_attempt_at = statement_timestamp() - interval '1 second'
                WHERE event_id = ? AND status = 'PENDING'
                """)) {
            sql.setObject(1, claim.eventId());
            assertEquals(1, sql.executeUpdate());
        }
    }

    private static void assertPublished(Connection db, String bootstrap, OutboxStore.Claim claim) throws Exception {
        try (var sql = db.prepareStatement("""
                SELECT status, attempt_count, published_topic, published_partition, published_offset
                FROM orders_app.outbox_events WHERE event_id = ?
                """)) {
            sql.setObject(1, claim.eventId());
            try (var row = sql.executeQuery()) {
                assertTrue(row.next());
                assertEquals("PUBLISHED", row.getString("status"));
                assertEquals(3, row.getLong("attempt_count"));
                assertEquals(OutboxRelay.TOPIC, row.getString("published_topic"));
                var location = new TopicPartition(row.getString("published_topic"), row.getInt("published_partition"));
                long offset = row.getLong("published_offset");
                try (var consumer = new KafkaConsumer<>(Map.of("bootstrap.servers", bootstrap,
                        "enable.auto.commit", false), new StringDeserializer(), new ByteArrayDeserializer())) {
                    consumer.assign(List.of(location));
                    consumer.seek(location, offset);
                    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                    while (System.nanoTime() < deadline) {
                        for (var message : consumer.poll(Duration.ofMillis(300))) {
                            if (message.offset() == offset) {
                                assertEquals(claim.aggregateId().toString(), message.key());
                                assertArrayEquals(claim.envelope(), message.value());
                                return;
                            }
                        }
                    }
                    throw new AssertionError("No broker record at the persisted ACK position");
                }
            }
        }
    }
}
