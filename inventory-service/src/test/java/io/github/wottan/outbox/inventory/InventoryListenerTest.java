package io.github.wottan.outbox.inventory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

class InventoryListenerTest {

    @Test
    void retriesOnlyConfirmedTransientsAndCommitsTheSinglePositionAfterBusinessReturns() {
        var attempts = new AtomicInteger();
        var slept = new ArrayList<Long>();
        var listener = new InventoryListener((event, record) -> {
            if (attempts.incrementAndGet() < 3) {
                throw new InventoryFailure(InventoryFailure.Code.DATABASE_TRANSIENT);
            }
            return InventoryOrders.Outcome.APPLIED;
        }, () -> 0, slept::add);
        try (var consumer = new RecordingConsumer()) {
            listener.onRecord(record(), consumer);
            assertEquals(3, attempts.get());
            assertEquals(List.of(200L, 500L), slept);
            assertEquals(1, consumer.commits);
        }
    }

    @Test
    void refusesAnotherAttemptWhenBudgetCannotCoverJdbcAndOffset() {
        var clock = new AtomicLong();
        var listener = new InventoryListener((event, record) -> {
            clock.set(Duration.ofSeconds(27).toNanos());
            throw new InventoryFailure(InventoryFailure.Code.DATABASE_TRANSIENT);
        }, clock::get, delay -> fail("Must not sleep without the restart budget"));
        try (var consumer = new RecordingConsumer()) {
            assertEquals(InventoryFailure.Code.BUDGET_EXHAUSTED,
                    assertThrows(InventoryFailure.class, () -> listener.onRecord(record(), consumer)).code());
            assertEquals(0, consumer.commits);
        }
    }

    @Test
    void stopsWithoutOffsetOnPermanentOrUnknownDatabaseOutcome() {
        for (var code : List.of(InventoryFailure.Code.EVENT_ID_COLLISION, InventoryFailure.Code.DATABASE_UNKNOWN)) {
            var listener = new InventoryListener((event, record) -> {
                throw new InventoryFailure(code);
            }, () -> 0, delay -> fail("Must not retry permanent or ambiguous results"));
            try (var consumer = new RecordingConsumer()) {
                assertEquals(code, assertThrows(InventoryFailure.class, () -> listener.onRecord(record(), consumer)).code());
                assertEquals(0, consumer.commits);
            }
        }
    }

    @Test
    void rejectsAnInvalidOrMismatchedEnvelopeBeforeBusinessProcessing() {
        var listener = new InventoryListener((event, record) -> fail("Invalid record reached the database"),
                () -> 0, delay -> fail("Must not retry invalid events"));
        var good = record();
        byte[] duplicate = new String(good.value(), StandardCharsets.UTF_8)
                .replace("\"quantity\":1", "\"quantity\":1,\"quantity\":2").getBytes(StandardCharsets.UTF_8);
        var invalid = List.of(
                new ConsumerRecord<>(good.topic(), 0, 4, good.key(), duplicate),
                new ConsumerRecord<>(good.topic(), 0, 4, new byte[]{1}, good.value()),
                new ConsumerRecord<>(good.topic(), 0, 4, good.key(), new byte[]{(byte) 0xff}),
                new ConsumerRecord<>(good.topic(), 0, 4, good.key(), new byte[65_537]));
        try (var consumer = new RecordingConsumer()) {
            for (var record : invalid) {
                assertEquals(InventoryFailure.Code.INVALID_EVENT,
                        assertThrows(InventoryFailure.class, () -> listener.onRecord(record, consumer)).code());
            }
            assertEquals(0, consumer.commits);
        }
    }

    private static ConsumerRecord<byte[], byte[]> record() {
        String aggregate = "123e4567-e89b-42d3-a456-426614174000";
        byte[] body = """
                {"eventId":"123e4567-e89b-42d3-a456-426614174001","eventType":"OrderCreated","eventVersion":1,
                 "aggregateId":"%s","correlationId":"123e4567-e89b-42d3-a456-426614174002",
                 "occurredAt":"2026-12-06T12:30:00Z","payload":{"items":[{"sku":"LAB-A","quantity":1}]}}
                """.formatted(aggregate).getBytes(StandardCharsets.UTF_8);
        byte[] key = aggregate.getBytes(StandardCharsets.US_ASCII);
        return new ConsumerRecord<>(InventoryEvent.TOPIC, 1, 4, 0L, TimestampType.CREATE_TIME,
                key.length, body.length, key, body, new org.apache.kafka.common.header.internals.RecordHeaders(),
                Optional.of(2));
    }

    private static final class RecordingConsumer extends MockConsumer<byte[], byte[]> {
        private int commits;

        private RecordingConsumer() {
            super("earliest");
        }

        @Override
        public synchronized void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout) {
            assertEquals(Map.of(new TopicPartition(InventoryEvent.TOPIC, 1),
                    new OffsetAndMetadata(5, Optional.of(2), "")), offsets);
            assertEquals(Duration.ofSeconds(3), timeout);
            commits++;
        }
    }
}
