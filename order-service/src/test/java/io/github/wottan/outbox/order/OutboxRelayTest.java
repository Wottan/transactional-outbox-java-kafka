package io.github.wottan.outbox.order;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.JdbcTransactionManager;

class OutboxRelayTest {

    @Test
    void waitsForBrokerMetadataBeforeMarkingPublished() throws Exception {
        FakeStore store = new FakeStore(claim());
        var started = new CountDownLatch(1);
        var ack = new CompletableFuture<RecordMetadata>();
        var relay = relay(store, record -> {
            assertEquals(store.claim.aggregateId().toString(), record.key());
            assertArrayEquals(store.claim.envelope(), record.value());
            started.countDown();
            return ack;
        }, Duration.ofSeconds(5));
        try (var worker = Executors.newSingleThreadExecutor()) {
            var task = worker.submit(relay::pollOnce);
            assertTrue(started.await(4, TimeUnit.SECONDS));
            assertNull(store.outcome);
            ack.complete(ack());
            task.get(4, TimeUnit.SECONDS);
            assertEquals("PUBLISHED", store.outcome);
        }
    }

    @Test
    void timesOutAndSchedulesRetryWithoutChangingEventBytes() {
        FakeStore store = new FakeStore(claim());
        var future = new CompletableFuture<RecordMetadata>();
        relay(store, record -> future, Duration.ofMillis(5)).pollOnce();
        assertEquals("KAFKA_SEND_UNCERTAIN", store.outcome);
        assertEquals(Duration.ofMillis(500), store.delay);
        future.complete(ack());
        assertEquals("KAFKA_SEND_UNCERTAIN", store.outcome);
    }

    @Test
    void blocksPermanentKafkaErrorsAndInvalidLocalPayloads() {
        FakeStore store = new FakeStore(claim());
        relay(store, record -> CompletableFuture.failedFuture(new TopicAuthorizationException("test")),
                Duration.ofSeconds(1)).pollOnce();
        assertEquals("KAFKA_ACCESS_DENIED", store.outcome);

        var valid = claim();
        var invalid = new OutboxStore.Claim(valid.eventId(), UUID.randomUUID(), valid.correlationId(),
                valid.occurredAt(), valid.envelope(), valid.token(), valid.attempt());
        FakeStore corrupted = new FakeStore(invalid);
        relay(corrupted, record -> fail("Invalid envelope must not reach Kafka"), Duration.ofSeconds(1)).pollOnce();
        assertEquals("INVALID_ENVELOPE", corrupted.outcome);
    }

    @Test
    void anUncertainSqlFinalizationAfterAckDoesNotScheduleAnImmediateRetry() {
        FakeStore store = new FakeStore(claim());
        store.failFinalization = true;
        relay(store, record -> CompletableFuture.completedFuture(ack()), Duration.ofSeconds(1)).pollOnce();
        assertEquals(1, store.publications);
        assertNull(store.outcome);
    }

    @Test
    void blocksAProducerConfigurationFailureEvenWhenWrapped() {
        FakeStore store = new FakeStore(claim());
        relay(store, record -> {
            throw new IllegalStateException("producer creation failed", new ConfigException("test"));
        }, Duration.ofSeconds(1)).pollOnce();
        assertEquals("KAFKA_CONFIGURATION", store.outcome);
        assertNull(store.delay);
    }

    @Test
    void capsExponentialBackoff() {
        var relay = relay(new FakeStore(claim()), record -> fail(), Duration.ofSeconds(1));
        assertEquals(Duration.ofMillis(500), relay.retryDelay(1));
        assertEquals(Duration.ofSeconds(1), relay.retryDelay(2));
        assertEquals(Duration.ofSeconds(2), relay.retryDelay(3));
        assertEquals(Duration.ofSeconds(30), relay.retryDelay(Long.MAX_VALUE));
    }

    private static OutboxRelay relay(FakeStore store, OutboxRelay.Sender sender, Duration wait) {
        return new OutboxRelay(store, sender, Duration.ofSeconds(45), wait, 0);
    }

    private static RecordMetadata ack() {
        return new RecordMetadata(new TopicPartition(OutboxRelay.TOPIC, 1), 4, 0, 0, 0, 0);
    }

    private static OutboxStore.Claim claim() {
        UUID event = UUID.randomUUID();
        UUID aggregate = UUID.randomUUID();
        UUID correlation = UUID.randomUUID();
        var when = OffsetDateTime.parse("2026-12-06T12:30:00Z");
        byte[] bytes = """
                {"eventId":"%s","eventType":"OrderCreated","eventVersion":1,"aggregateId":"%s",
                 "occurredAt":"%s","correlationId":"%s","payload":{"items":[{"sku":"LAB-A","quantity":2}]}}
                """.formatted(event, aggregate, when.toInstant(), correlation).getBytes(StandardCharsets.UTF_8);
        return new OutboxStore.Claim(event, aggregate, correlation, when, bytes, UUID.randomUUID(), 1);
    }

    private static final class FakeStore extends OutboxStore {
        private final Claim claim;
        private volatile String outcome;
        private Duration delay;
        private boolean failFinalization;
        private int publications;

        private FakeStore(Claim claim) {
            super(new JdbcTemplate(), new JdbcTransactionManager());
            this.claim = claim;
        }

        @Override
        Optional<Claim> claim(Duration lease) {
            return Optional.of(claim);
        }

        @Override
        boolean published(Claim claim, RecordMetadata ack) {
            publications++;
            if (failFinalization) {
                throw new DataAccessResourceFailureException("test");
            }
            outcome = "PUBLISHED";
            return true;
        }

        @Override
        boolean retry(Claim claim, Duration delay, String code) {
            outcome = code;
            this.delay = delay;
            return true;
        }

        @Override
        boolean block(Claim claim, String code) {
            outcome = code;
            return true;
        }
    }
}
