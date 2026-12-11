package io.github.wottan.outbox.order;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionSynchronizationManager;

class OutboxRelay {

    static final String TOPIC = "orders.created.v1";
    private static final Logger LOGGER = LoggerFactory.getLogger(OutboxRelay.class);
    private static final long BACKOFF_LIMIT_MS = 30_000;

    private final OutboxStore store;
    private final Sender sender;
    private final Duration lease;
    private final Duration ackWait;
    private final double jitter;

    OutboxRelay(OutboxStore store, Sender sender, Duration lease, Duration ackWait, double jitter) {
        if (!(jitter >= 0 && jitter <= 1)) {
            throw new IllegalArgumentException("Outbox retry jitter must be between 0 and 1");
        }
        this.store = store;
        this.sender = sender;
        this.lease = lease;
        this.ackWait = ackWait;
        this.jitter = jitter;
    }

    @Scheduled(fixedDelayString = "${orders.outbox.poll-ms:500}")
    void pollOnce() {
        if (Thread.currentThread().isInterrupted()) {
            return;
        }
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("Outbox relay must run outside any caller transaction");
        }
        OutboxStore.Claim claim = null;
        try {
            claim = store.claim(lease).orElse(null);
            if (claim != null) {
                publish(claim);
            }
        } catch (DataAccessException | TransactionException databaseFailure) {
            // A failed or uncertain DB finalization leaves its durable state for the next poll.
            LOGGER.warn("Outbox database operation failed eventId={}", claim == null ? null : claim.eventId());
        }
    }

    private void publish(OutboxStore.Claim claim) {
        if (!OutboxEnvelope.valid(claim)) {
            record(claim, "INVALID_ENVELOPE", store.block(claim, "INVALID_ENVELOPE"));
            return;
        }

        RecordMetadata ack;
        try {
            var record = new ProducerRecord<>(TOPIC, null, claim.occurredAt().toInstant().toEpochMilli(),
                    claim.aggregateId().toString(), claim.envelope());
            ack = sender.send(record).get(ackWait.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            LOGGER.warn("Outbox interrupted; claim left for lease recovery eventId={}", claim.eventId());
            return;
        } catch (ExecutionException | TimeoutException | RuntimeException failure) {
            handleFailure(claim, failure);
            return;
        }

        if (ack == null || !TOPIC.equals(ack.topic()) || ack.partition() < 0 || !ack.hasOffset() || ack.offset() < 0) {
            record(claim, "INVALID_ACK", store.retry(claim, retryDelay(claim.attempt()), "INVALID_ACK"));
            return;
        }
        record(claim, "PUBLISHED", store.published(claim, ack));
    }

    private void handleFailure(OutboxStore.Claim claim, Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof AuthorizationException || cause instanceof AuthenticationException) {
                record(claim, "KAFKA_ACCESS_DENIED", store.block(claim, "KAFKA_ACCESS_DENIED"));
                return;
            }
            if (cause instanceof ConfigException) {
                record(claim, "KAFKA_CONFIGURATION", store.block(claim, "KAFKA_CONFIGURATION"));
                return;
            }
            if (cause instanceof RecordTooLargeException || cause instanceof SerializationException
                    || cause instanceof InvalidTopicException) {
                record(claim, "KAFKA_INVALID_RECORD", store.block(claim, "KAFKA_INVALID_RECORD"));
                return;
            }
        }
        record(claim, "KAFKA_SEND_UNCERTAIN", store.retry(claim, retryDelay(claim.attempt()), "KAFKA_SEND_UNCERTAIN"));
    }

    Duration retryDelay(long attempt) {
        long base = Math.min(BACKOFF_LIMIT_MS, 500L << (int) Math.min(6, Math.max(0, attempt - 1)));
        long extra = Math.min(BACKOFF_LIMIT_MS - base, (long) (base * jitter));
        return Duration.ofMillis(base + ThreadLocalRandom.current().nextLong(extra + 1));
    }

    private static void record(OutboxStore.Claim claim, String outcome, boolean applied) {
        LOGGER.info("Outbox finalization eventId={} correlationId={} attempt={} outcome={} applied={}",
                claim.eventId(), claim.correlationId(), claim.attempt(), outcome, applied);
    }

    @FunctionalInterface
    interface Sender {
        CompletableFuture<RecordMetadata> send(ProducerRecord<String, byte[]> record);
    }
}
