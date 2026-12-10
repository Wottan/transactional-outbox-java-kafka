package io.github.wottan.outbox.order;

import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionTimedOutException;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

@Service
public class OrderService {

    private static final Logger LOGGER = LoggerFactory.getLogger(OrderService.class);
    private static final String CREATED = "CREATED";
    private static final String EVENT_TYPE = "OrderCreated";
    private static final short EVENT_VERSION = 1;

    private final JdbcTemplate jdbc;
    private final TransactionTemplate writeTransaction;
    private final JsonMapper json;

    OrderService(JdbcTemplate jdbc, PlatformTransactionManager transactionManager, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
        writeTransaction = new TransactionTemplate(transactionManager);
        writeTransaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        writeTransaction.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        writeTransaction.setTimeout(4);
    }

    public Order create(List<Order.Item> items, UUID correlationId) {
        UUID orderId = UUID.randomUUID();
        UUID eventId;
        do {
            eventId = UUID.randomUUID();
        } while (eventId.equals(orderId));
        UUID newEventId = eventId;
        List<Order.Item> sorted = items.stream().sorted(Comparator.comparing(Order.Item::sku)).toList();
        CommitProgress commit = new CommitProgress();
        try {
            Order order = writeTransaction.execute(status -> {
                TransactionSynchronizationManager.registerSynchronization(commit);
                OffsetDateTime occurred = Instant.now().truncatedTo(ChronoUnit.MICROS).atOffset(ZoneOffset.UTC);
                String timestamp = occurred.toInstant().toString();
                Order created = new Order(orderId, CREATED, timestamp, correlationId, sorted);
                byte[] envelope = json.writeValueAsBytes(new OrderCreated(
                        newEventId, EVENT_TYPE, EVENT_VERSION, orderId, timestamp, correlationId, new Payload(sorted)));
                jdbc.update("""
                        INSERT INTO orders_app.orders (order_id, correlation_id, status, created_at)
                        VALUES (?, ?, ?, ?)
                        """, orderId, correlationId, CREATED, occurred);
                jdbc.batchUpdate("""
                        INSERT INTO orders_app.order_items (order_id, sku, quantity) VALUES (?, ?, ?)
                        """, sorted.stream().map(item -> new Object[]{orderId, item.sku(), item.quantity()}).toList());
                jdbc.update("""
                        INSERT INTO orders_app.outbox_events
                            (event_id, aggregate_id, correlation_id, event_type, event_version, occurred_at,
                             envelope, status, next_attempt_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING', ?)
                        """, newEventId, orderId, correlationId, EVENT_TYPE, EVENT_VERSION, occurred, envelope, occurred);
                return created;
            });
            LOGGER.info("Order committed orderId={} eventId={} correlationId={}", orderId, newEventId, correlationId);
            return order;
        } catch (RuntimeException failure) {
            String state = sqlState(failure);
            Failure reason = writeFailure(failure, state, commit);
            LOGGER.warn("Order write failure reason={} orderId={} eventId={} correlationId={}",
                    reason, orderId, newEventId, correlationId);
            throw new PersistenceFailure(reason, correlationId, failure);
        }
    }

    public Optional<Order> find(UUID orderId) {
        try {
            return jdbc.query("""
                    SELECT o.order_id, o.correlation_id, o.status, o.created_at, i.sku, i.quantity
                    FROM orders_app.orders o JOIN orders_app.order_items i ON i.order_id = o.order_id
                    WHERE o.order_id = ? ORDER BY i.sku COLLATE "C"
                    """, rows -> {
                if (!rows.next()) {
                    return Optional.empty();
                }
                String createdAt = rows.getObject("created_at", OffsetDateTime.class).toInstant().toString();
                UUID correlationId = rows.getObject("correlation_id", UUID.class);
                String status = rows.getString("status");
                List<Order.Item> items = new ArrayList<>();
                do {
                    items.add(new Order.Item(rows.getString("sku"), rows.getInt("quantity")));
                } while (rows.next());
                return Optional.of(new Order(orderId, status, createdAt, correlationId, List.copyOf(items)));
            }, orderId);
        } catch (DataAccessException failure) {
            Failure reason = unavailable(failure, sqlState(failure)) ? Failure.UNAVAILABLE : Failure.READ_FAILED;
            LOGGER.warn("Order read failure reason={} orderId={}", reason, orderId);
            throw new PersistenceFailure(reason, null, failure);
        }
    }

    private static Failure writeFailure(RuntimeException failure, String state, CommitProgress commit) {
        if (commit.started) {
            boolean rejected = state != null
                    && (state.startsWith("23") || state.equals("40001") || state.equals("40P01"));
            boolean lostReply = state != null
                    ? state.startsWith("08") || state.equals("40003") || state.equals("57P01") || state.equals("57P02")
                    : failure instanceof DataAccessResourceFailureException
                            || failure instanceof RecoverableDataAccessException;
            // A later rollback can succeed even when the original COMMIT already took effect.
            if (lostReply || (!rejected && commit.completion == TransactionSynchronization.STATUS_UNKNOWN)) {
                return Failure.COMMIT_UNKNOWN;
            }
        }
        return unavailable(failure, state) ? Failure.UNAVAILABLE : Failure.WRITE_FAILED;
    }

    private static boolean unavailable(RuntimeException failure, String state) {
        if (state != null && (state.startsWith("08") || state.startsWith("53")
                || state.equals("57P01") || state.equals("57P02") || state.equals("57P03"))) {
            return true;
        }
        return failure instanceof CannotCreateTransactionException
                || failure instanceof DataAccessResourceFailureException
                || failure instanceof RecoverableDataAccessException
                || failure instanceof TransientDataAccessException
                || failure instanceof TransactionTimedOutException;
    }

    private static String sqlState(Throwable failure) {
        for (Throwable current = failure; current != null; current = current.getCause()) {
            if (current instanceof SQLException sql && sql.getSQLState() != null) {
                return sql.getSQLState();
            }
        }
        return null;
    }

    private static final class CommitProgress implements TransactionSynchronization {
        private boolean started;
        private int completion = STATUS_UNKNOWN;

        @Override
        public void beforeCommit(boolean readOnly) {
            started = true;
        }

        @Override
        public void afterCompletion(int status) {
            completion = status;
        }
    }

    private record OrderCreated(UUID eventId, String eventType, short eventVersion, UUID aggregateId,
                                String occurredAt, UUID correlationId, Payload payload) {}

    private record Payload(List<Order.Item> items) {}

    public enum Failure { UNAVAILABLE, COMMIT_UNKNOWN, WRITE_FAILED, READ_FAILED }

    public static final class PersistenceFailure extends RuntimeException {
        private final Failure reason;
        private final UUID correlationId;

        private PersistenceFailure(Failure reason, UUID correlationId, RuntimeException cause) {
            super(reason.name(), cause);
            this.reason = reason;
            this.correlationId = correlationId;
        }

        public Failure reason() {
            return reason;
        }

        public UUID correlationId() {
            return correlationId;
        }
    }
}
