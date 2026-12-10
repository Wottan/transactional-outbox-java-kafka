package io.github.wottan.outbox.inventory;

import static io.github.wottan.outbox.inventory.InventoryFailure.Code.BUDGET_EXHAUSTED;
import static io.github.wottan.outbox.inventory.InventoryFailure.Code.DATABASE_TRANSIENT;
import static io.github.wottan.outbox.inventory.InventoryFailure.Code.INTERRUPTED;
import static io.github.wottan.outbox.inventory.InventoryFailure.Code.OFFSET_COMMIT_FAILED;

import java.time.Duration;
import java.util.Map;
import java.util.function.LongSupplier;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
class InventoryListener {

    static final String LISTENER_ID = "inventory-orders";
    private static final Logger LOGGER = LoggerFactory.getLogger(InventoryListener.class);
    private static final Duration RECORD_BUDGET = Duration.ofSeconds(40);
    private static final Duration JDBC_RESERVE = Duration.ofSeconds(10);
    private static final Duration COMMIT_TIMEOUT = Duration.ofSeconds(3);
    private static final long[] BACKOFF_MS = {200, 500};

    private final Processor processor;
    private final LongSupplier nanoTime;
    private final Sleeper sleeper;

    @Autowired
    InventoryListener(InventoryOrders orders) {
        this(orders::apply, System::nanoTime, Thread::sleep);
    }

    InventoryListener(Processor processor, LongSupplier nanoTime, Sleeper sleeper) {
        this.processor = processor;
        this.nanoTime = nanoTime;
        this.sleeper = sleeper;
    }

    @KafkaListener(id = LISTENER_ID, idIsGroup = false, topics = InventoryEvent.TOPIC,
            containerFactory = "inventoryKafkaListenerContainerFactory",
            autoStartup = "${inventory.listener.enabled:true}")
    void onRecord(ConsumerRecord<byte[], byte[]> record, Consumer<byte[], byte[]> consumer) {
        long started = nanoTime.getAsLong();
        InventoryEvent event = null;
        try {
            event = InventoryEvent.parse(record);
            InventoryOrders.Outcome outcome = applyWithRetry(event, record, started);
            requireBudget(started, COMMIT_TIMEOUT.toNanos());
            long commitStarted = nanoTime.getAsLong();
            try {
                consumer.commitSync(Map.of(new TopicPartition(record.topic(), record.partition()),
                        new OffsetAndMetadata(Math.addExact(record.offset(), 1), record.leaderEpoch(), "")), COMMIT_TIMEOUT);
            } catch (RuntimeException failure) {
                throw new InventoryFailure(OFFSET_COMMIT_FAILED);
            }
            LOGGER.info("Inventory eventId={} correlationId={} outcome={} offset={} commitMs={} elapsedMs={}",
                    event.eventId(), event.correlationId(), outcome, record.offset(),
                    Duration.ofNanos(nanoTime.getAsLong() - commitStarted).toMillis(),
                    Duration.ofNanos(nanoTime.getAsLong() - started).toMillis());
        } catch (InventoryFailure failure) {
            LOGGER.warn("Inventory listener stopping code={} topic={} partition={} offset={} eventId={}",
                    failure.code(), record.topic(), record.partition(), record.offset(),
                    event == null ? null : event.eventId());
            throw failure;
        }
    }

    private InventoryOrders.Outcome applyWithRetry(
            InventoryEvent event, ConsumerRecord<byte[], byte[]> record, long started) {
        for (int attempt = 0; ; attempt++) {
            requireBudget(started, JDBC_RESERVE.toNanos() + COMMIT_TIMEOUT.toNanos());
            try {
                return processor.apply(event, record);
            } catch (InventoryFailure failure) {
                if (failure.code() != DATABASE_TRANSIENT || attempt == BACKOFF_MS.length) {
                    throw failure;
                }
                long delay = BACKOFF_MS[attempt];
                requireBudget(started, Duration.ofMillis(delay).plus(JDBC_RESERVE).plus(COMMIT_TIMEOUT).toNanos());
                try {
                    sleeper.sleep(delay);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new InventoryFailure(INTERRUPTED);
                }
            }
        }
    }

    private void requireBudget(long started, long needed) {
        if (Thread.currentThread().isInterrupted()) {
            throw new InventoryFailure(INTERRUPTED);
        }
        if (nanoTime.getAsLong() - started > RECORD_BUDGET.toNanos() - needed) {
            throw new InventoryFailure(BUDGET_EXHAUSTED);
        }
    }

    @FunctionalInterface
    interface Processor {
        InventoryOrders.Outcome apply(InventoryEvent event, ConsumerRecord<byte[], byte[]> record);
    }

    @FunctionalInterface
    interface Sleeper {
        void sleep(long milliseconds) throws InterruptedException;
    }
}
