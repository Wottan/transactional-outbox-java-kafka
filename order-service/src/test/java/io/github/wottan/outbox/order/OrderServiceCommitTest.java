package io.github.wottan.outbox.order;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;
import tools.jackson.databind.json.JsonMapper;

class OrderServiceCommitTest {

    @ParameterizedTest
    @ValueSource(strings = {"08006", "40003"})
    void aLaterRollbackDoesNotDisproveACommitWhoseReplyWasLost(String state) {
        var failure = new DataAccessResourceFailureException("test", new SQLException("test", state));
        assertCommitFailure(failure, OrderService.Failure.COMMIT_UNKNOWN);
    }

    @Test
    void aDefinitivelyRejectedCommitIsAPersistenceFailure() {
        var failure = new DataIntegrityViolationException("test", new SQLException("test", "23514"));
        assertCommitFailure(failure, OrderService.Failure.WRITE_FAILED);
    }

    private static void assertCommitFailure(RuntimeException commitFailure, OrderService.Failure expected) {
        var transactions = new FailedCommitManager(commitFailure);
        var jdbc = new JdbcTemplate() {
            @Override
            public int update(String sql, Object... args) {
                return 1;
            }

            @Override
            public int[] batchUpdate(String sql, List<? extends Object[]> args) {
                return new int[]{1};
            }
        };
        var service = new OrderService(jdbc, transactions, JsonMapper.builder().build());
        UUID correlationId = UUID.randomUUID();
        var result = assertThrows(OrderService.PersistenceFailure.class,
                () -> service.create(List.of(new Order.Item("LAB-A", 1)), correlationId));
        assertEquals(expected, result.reason());
        assertEquals(correlationId, result.correlationId());
        assertEquals(1, transactions.commits);
        assertEquals(1, transactions.rollbacks);
    }

    private static final class FailedCommitManager extends AbstractPlatformTransactionManager {
        private final RuntimeException failure;
        private int commits;
        private int rollbacks;

        private FailedCommitManager(RuntimeException failure) {
            this.failure = failure;
            setRollbackOnCommitFailure(true);
        }

        @Override
        protected Object doGetTransaction() {
            return new Object();
        }

        @Override
        protected void doBegin(Object transaction, TransactionDefinition definition) {}

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
            commits++;
            throw failure;
        }

        @Override
        protected void doRollback(DefaultTransactionStatus status) {
            rollbacks++;
        }
    }
}
