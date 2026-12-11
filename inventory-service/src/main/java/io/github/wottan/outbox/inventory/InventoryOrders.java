package io.github.wottan.outbox.inventory;

import static io.github.wottan.outbox.inventory.InventoryFailure.Code.DATABASE_PERMANENT;
import static io.github.wottan.outbox.inventory.InventoryFailure.Code.DATABASE_TRANSIENT;
import static io.github.wottan.outbox.inventory.InventoryFailure.Code.DATABASE_UNKNOWN;
import static io.github.wottan.outbox.inventory.InventoryFailure.Code.EVENT_ID_COLLISION;

import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import javax.sql.DataSource;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ResultSetExtractor;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.stereotype.Service;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionTimedOutException;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

@Service
class InventoryOrders {

    private static final long TRANSACTION_NANOS = Duration.ofSeconds(4).toNanos();
    private final JdbcTemplate jdbc;
    private final DataSource dataSource;
    private final TransactionTemplate transaction;

    InventoryOrders(JdbcTemplate jdbc, DataSource dataSource, PlatformTransactionManager manager) {
        this.jdbc = jdbc;
        this.dataSource = dataSource;
        transaction = new TransactionTemplate(manager);
        transaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        transaction.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        transaction.setTimeout(4);
    }

    Outcome apply(InventoryEvent event, ConsumerRecord<byte[], byte[]> record) {
        var progress = new TransactionProgress();
        try {
            return transaction.execute(status -> {
                progress.entered = true;
                long deadline = System.nanoTime() + TRANSACTION_NANOS;
                Connection connection = DataSourceUtils.getConnection(dataSource);
                DataSourceUtils.releaseConnection(connection, dataSource);
                TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                    @Override
                    public void beforeCommit(boolean readOnly) {
                        checkDeadline(deadline);
                        progress.commitStarted = true;
                    }

                    @Override
                    public void afterCompletion(int status) {
                        progress.completion = status;
                        if (status == STATUS_UNKNOWN && dataSource instanceof HikariDataSource pool) {
                            pool.evictConnection(connection);
                        }
                    }
                });
                jdbc.execute("SET LOCAL lock_timeout = '500ms'");
                jdbc.execute("SET LOCAL statement_timeout = '1500ms'");
                checkDeadline(deadline);
                boolean inserted = jdbc.query("""
                        INSERT INTO inventory_app.processed_order_events
                            (event_id, aggregate_id, correlation_id, envelope, outcome,
                             first_topic, first_partition, first_offset)
                        VALUES (?, ?, ?, CAST(? AS jsonb), 'PROCESSING', ?, ?, ?)
                        ON CONFLICT (event_id) DO NOTHING
                        RETURNING event_id
                        """, (ResultSetExtractor<Boolean>) rows -> rows.next(), event.eventId(), event.aggregateId(),
                        event.correlationId(), event.envelope(), record.topic(), record.partition(), record.offset());
                checkDeadline(deadline);
                if (!inserted) {
                    return duplicate(event);
                }

                Outcome outcome = reserve(event, deadline);
                checkDeadline(deadline);
                if (jdbc.update("""
                        UPDATE inventory_app.processed_order_events
                        SET outcome = ?, processed_at = statement_timestamp()
                        WHERE event_id = ? AND outcome = 'PROCESSING'
                        """, outcome.name(), event.eventId()) != 1) {
                    throw new InventoryFailure(DATABASE_PERMANENT);
                }
                return outcome;
            });
        } catch (RuntimeException failure) {
            throw classify(failure, progress);
        }
    }

    private Outcome duplicate(InventoryEvent event) {
        return jdbc.query("""
                SELECT envelope = CAST(? AS jsonb), outcome FROM inventory_app.processed_order_events WHERE event_id = ?
                """, rows -> {
            if (!rows.next() || "PROCESSING".equals(rows.getString(2))) {
                throw new InventoryFailure(DATABASE_PERMANENT);
            }
            if (!rows.getBoolean(1)) {
                throw new InventoryFailure(EVENT_ID_COLLISION);
            }
            return Outcome.DUPLICATE;
        }, event.envelope(), event.eventId());
    }

    private Outcome reserve(InventoryEvent event, long deadline) {
        boolean missing = false;
        boolean insufficient = false;
        // Contract validation enforces strictly ascending ASCII SKU order.
        for (InventoryEvent.Item item : event.items()) {
            checkDeadline(deadline);
            var available = jdbc.query("""
                    SELECT available_units FROM inventory_app.inventory_stock WHERE sku = ? FOR UPDATE
                    """, (rows, index) -> rows.getInt(1), item.sku());
            if (available.isEmpty()) {
                missing = true;
            } else if (available.getFirst() < item.quantity()) {
                insufficient = true;
            }
        }
        if (missing) {
            return Outcome.REJECTED_UNKNOWN_SKU;
        }
        if (insufficient) {
            return Outcome.REJECTED_INSUFFICIENT_STOCK;
        }
        for (InventoryEvent.Item item : event.items()) {
            checkDeadline(deadline);
            if (jdbc.update("""
                    UPDATE inventory_app.inventory_stock
                    SET available_units = available_units - ?, updated_at = statement_timestamp()
                    WHERE sku = ?
                    """, item.quantity(), item.sku()) != 1) {
                throw new InventoryFailure(DATABASE_PERMANENT);
            }
        }
        return Outcome.APPLIED;
    }

    private static InventoryFailure classify(RuntimeException failure, TransactionProgress progress) {
        String state = null;
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException sql && sql.getSQLState() != null) {
                state = sql.getSQLState();
                break;
            }
        }
        boolean lostCommitReply = progress.commitStarted && (state == null || state.startsWith("08")
                || state.equals("40003") || state.equals("57P01") || state.equals("57P02"));
        if (lostCommitReply || (progress.entered && progress.completion != TransactionSynchronization.STATUS_ROLLED_BACK)) {
            return new InventoryFailure(DATABASE_UNKNOWN);
        }
        if (failure instanceof InventoryFailure known) {
            return known;
        }
        boolean transientFailure = failure instanceof TransientDataAccessException
                || failure instanceof TransactionTimedOutException
                || (state != null && (state.equals("55P03") || state.equals("57014")
                        || state.equals("40001") || state.equals("40P01")
                        || state.startsWith("08") || state.startsWith("53") || state.equals("57P01")
                        || state.equals("57P02") || state.equals("57P03")))
                || (!progress.entered && state == null && failure instanceof CannotCreateTransactionException);
        return new InventoryFailure(transientFailure ? DATABASE_TRANSIENT : DATABASE_PERMANENT);
    }

    private static void checkDeadline(long deadline) {
        if (System.nanoTime() - deadline >= 0) {
            throw new TransactionTimedOutException("Inventory transaction deadline exceeded");
        }
    }

    enum Outcome { APPLIED, REJECTED_INSUFFICIENT_STOCK, REJECTED_UNKNOWN_SKU, DUPLICATE }

    private static final class TransactionProgress {
        private boolean entered;
        private boolean commitStarted;
        private int completion = TransactionSynchronization.STATUS_UNKNOWN;
    }
}
