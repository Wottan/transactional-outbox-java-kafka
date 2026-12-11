package io.github.wottan.outbox.order;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

@Repository
class OutboxStore {

    private static final String OWNED = " WHERE event_id = ? AND status = 'IN_FLIGHT' AND claim_token = ?";

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;

    OutboxStore(JdbcTemplate jdbc, PlatformTransactionManager manager) {
        this.jdbc = jdbc;
        transaction = new TransactionTemplate(manager);
        transaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        transaction.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        transaction.setTimeout(4);
    }

    Optional<Claim> claim(Duration lease) {
        return transaction.execute(ignored -> jdbc.query("""
                WITH candidate AS (
                    SELECT event_id
                    FROM orders_app.outbox_events
                    WHERE (status = 'PENDING' AND next_attempt_at <= statement_timestamp())
                       OR (status = 'IN_FLIGHT' AND lease_until <= statement_timestamp())
                    ORDER BY coalesce(next_attempt_at, lease_until), event_id
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE orders_app.outbox_events AS event
                SET status = 'IN_FLIGHT', claim_token = ?,
                    lease_until = statement_timestamp() + (? * interval '1 millisecond'),
                    next_attempt_at = NULL, attempt_count = event.attempt_count + 1
                FROM candidate
                WHERE event.event_id = candidate.event_id
                RETURNING event.event_id, event.aggregate_id, event.correlation_id, event.occurred_at,
                          event.envelope, event.claim_token, event.attempt_count
                """, rows -> rows.next()
                ? Optional.of(new Claim(rows.getObject("event_id", UUID.class),
                        rows.getObject("aggregate_id", UUID.class), rows.getObject("correlation_id", UUID.class),
                        rows.getObject("occurred_at", OffsetDateTime.class), rows.getBytes("envelope"),
                        rows.getObject("claim_token", UUID.class), rows.getLong("attempt_count")))
                : Optional.empty(), UUID.randomUUID(), lease.toMillis()));
    }

    boolean published(Claim claim, RecordMetadata ack) {
        return transaction.execute(ignored -> jdbc.update("""
                UPDATE orders_app.outbox_events
                SET status = 'PUBLISHED', published_at = statement_timestamp(), published_topic = ?,
                    published_partition = ?, published_offset = ?, claim_token = NULL, lease_until = NULL,
                    last_error_code = NULL
                """ + OWNED, ack.topic(), ack.partition(), ack.offset(), claim.eventId(), claim.token()) == 1);
    }

    boolean retry(Claim claim, Duration delay, String code) {
        return transaction.execute(ignored -> jdbc.update("""
                UPDATE orders_app.outbox_events
                SET status = 'PENDING', next_attempt_at = statement_timestamp() + (? * interval '1 millisecond'),
                    claim_token = NULL, lease_until = NULL, last_error_code = ?
                """ + OWNED, delay.toMillis(), code, claim.eventId(), claim.token()) == 1);
    }

    boolean block(Claim claim, String code) {
        return transaction.execute(ignored -> jdbc.update("""
                UPDATE orders_app.outbox_events
                SET status = 'BLOCKED', claim_token = NULL, lease_until = NULL, last_error_code = ?
                """ + OWNED, code, claim.eventId(), claim.token()) == 1);
    }

    record Claim(UUID eventId, UUID aggregateId, UUID correlationId, OffsetDateTime occurredAt,
                 byte[] envelope, UUID token, long attempt) {}
}
