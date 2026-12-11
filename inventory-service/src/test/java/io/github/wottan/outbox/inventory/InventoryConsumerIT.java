package io.github.wottan.outbox.inventory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicInteger;
import com.github.dockerjava.api.async.ResultCallback;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.Frame;
import com.github.dockerjava.api.model.Ports;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.event.ConsumerStoppedEvent;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

class InventoryConsumerIT {

    private static final String GROUP = "inventory-orders-v1";
    private static final TopicPartition PARTITION = new TopicPartition(InventoryEvent.TOPIC, 0);

    @Test
    void appliesRollsBackAndReplaysWithoutSkippingAfterFailures() throws Exception {
        var image = DockerImageName.parse(System.getProperty("pub004.kafka.test-image",
                "apache/kafka@sha256:8f325fc00143fed78eabe00b033a86747078bb06edc21345d06651f77ae44f30"))
                .asCompatibleSubstituteFor("apache/kafka");
        try (var kafka = new KafkaContainer(image)) {
            kafka.start();
            var settings = Map.<String, Object>of("bootstrap.servers", kafka.getBootstrapServers());
            try (var admin = Admin.create(settings);
                    var producer = new KafkaProducer<>(settings, new ByteArraySerializer(), new ByteArraySerializer())) {
                admin.createTopics(List.of(new NewTopic(InventoryEvent.TOPIC, 3, (short) 1)))
                        .all().get(15, TimeUnit.SECONDS);
                InventoryServiceBootstrapIT.withDatabase((url, runtime, migrator, password) -> {
                    try (var context = new SpringApplicationBuilder(InventoryServiceApplication.class).run(
                            "--server.port=0", "--inventory.listener.enabled=false",
                            "--spring.datasource.url=" + url, "--spring.datasource.password=" + runtime,
                            "--spring.flyway.url=" + url, "--spring.flyway.password=" + migrator,
                            "--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers());
                            var db = DriverManager.getConnection(url, "postgres", password)) {
                        try (var sql = db.createStatement()) {
                            sql.execute("INSERT INTO inventory_app.inventory_stock VALUES ('LAB-A', 10, now())");
                        }
                        var consumerFactory = context.getBean(DefaultKafkaConsumerFactory.class);
                        var injected = new AtomicBoolean();
                        addOffsetFault(consumerFactory, injected);
                        var stopped = new AtomicInteger();
                        context.addApplicationListener(event -> {
                            if (event instanceof ConsumerStoppedEvent) {
                                stopped.incrementAndGet();
                            }
                        });
                        var container = context.getBean(KafkaListenerEndpointRegistry.class)
                                .getListenerContainer(InventoryListener.LISTENER_ID);

                        Message first = message(2);
                        Message second = message(3);
                        assertEquals(0, publish(producer, first));
                        assertEquals(1, publish(producer, second));
                        container.start();
                        await(() -> injected.get() && stopped.get() >= 1 && !container.isRunning(),
                                "fail-stop after the offset fault");
                        assertEquals(1, committed(admin));
                        assertState(db, 5, 2);
                        assertOutcome(db, second.eventId(), "APPLIED", 1);

                        container.start();
                        await(() -> committed(admin) == 2, "redelivery confirmation");
                        assertState(db, 5, 2);
                        assertEquals(2, publish(producer, new Message(second.eventId(), second.aggregateId(),
                                "\n" + second.value() + "\n")));
                        await(() -> committed(admin) == 3, "equivalent duplicate confirmation");
                        assertState(db, 5, 2);
                        assertOutcome(db, second.eventId(), "APPLIED", 1);

                        assertEquals(3, publish(producer, new Message(second.eventId(), second.aggregateId(), "{")));
                        assertEquals(4, publish(producer, message(1)));
                        await(() -> stopped.get() >= 2 && !container.isRunning(), "fail-stop on invalid JSON");
                        assertEquals(3, committed(admin));
                        assertState(db, 5, 2);

                        var orders = context.getBean(InventoryOrders.class);
                        var collision = new Message(second.eventId(), second.aggregateId(),
                                second.value().replace("\"quantity\":3", "\"quantity\":4"));
                        assertEquals(InventoryFailure.Code.EVENT_ID_COLLISION,
                                assertThrows(InventoryFailure.class, () -> apply(orders, collision)).code());
                        assertState(db, 5, 2);
                        verifyRollback(db, orders);

                        Message insufficient = message(6);
                        Message unknown = message(1);
                        unknown = new Message(unknown.eventId(), unknown.aggregateId(),
                                unknown.value().replace("LAB-A", "LAB-UNKNOWN"));
                        assertEquals(InventoryOrders.Outcome.REJECTED_INSUFFICIENT_STOCK, apply(orders, insufficient));
                        assertEquals(InventoryOrders.Outcome.REJECTED_UNKNOWN_SKU, apply(orders, unknown));
                        assertState(db, 5, 4);
                    }
                });
            }
        }
    }

    @Test
    void provesConcurrentDedupeWaitAndWinnerRollbackAgainstPostgresLocks() throws Exception {
        InventoryServiceBootstrapIT.withDatabase((url, runtime, migrator, adminPassword) -> {
            try (var context = new SpringApplicationBuilder(InventoryServiceApplication.class).run(
                            "--server.port=0", "--inventory.listener.enabled=false",
                            "--spring.datasource.url=" + url, "--spring.datasource.password=" + runtime,
                            "--spring.flyway.url=" + url, "--spring.flyway.password=" + migrator,
                            "--spring.kafka.bootstrap-servers=127.0.0.1:1");
                    var observer = DriverManager.getConnection(url, "postgres", adminPassword)) {
                try (var statement = observer.createStatement()) {
                    statement.execute("INSERT INTO inventory_app.inventory_stock VALUES ('LAB-A', 20, now())");
                }
                Message rollback = message(3);
                try (var statement = observer.createStatement()) {
                    statement.execute("CREATE SEQUENCE inventory_app.test_insert_attempts");
                    statement.execute("""
                            CREATE FUNCTION inventory_app.test_event_insert_barrier() RETURNS trigger
                            LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
                            DECLARE attempt_no bigint;
                            BEGIN
                                PERFORM pg_advisory_xact_lock(18123456);
                                attempt_no := nextval('inventory_app.test_insert_attempts');
                                IF NEW.event_id = '%s'::uuid AND attempt_no = 2 THEN
                                    RAISE EXCEPTION USING ERRCODE = '23514', MESSAGE = 'fixture rollback winner';
                                END IF;
                                RETURN NEW;
                            END;
                            $$
                            """.formatted(rollback.eventId()));
                    statement.execute("""
                            CREATE TRIGGER test_event_insert_barrier AFTER INSERT
                            ON inventory_app.processed_order_events FOR EACH ROW
                            EXECUTE FUNCTION inventory_app.test_event_insert_barrier()
                            """);
                }
                InventoryOrders orders = context.getBean(InventoryOrders.class);
                Message duplicate = message(2);
                runConcurrentPair(url, adminPassword, orders, duplicate, false);
                runConcurrentPair(url, adminPassword, orders, rollback, true);
                try (var statement = observer.createStatement();
                        var row = statement.executeQuery("""
                                SELECT available_units,
                                       (SELECT count(*) FROM inventory_app.processed_order_events)
                                FROM inventory_app.inventory_stock WHERE sku = 'LAB-A'
                                """)) {
                    assertTrue(row.next());
                    assertEquals(15, row.getInt(1), "only each committed event applies its stock effect");
                    assertEquals(2, row.getInt(2), "the aborted marker is rolled back and the waiter wins");
                }
            }
        });
    }

    @Test
    void observesApplicationInversionAndIncreasingLogOffsetsAcrossPartitions() throws Exception {
        var image = DockerImageName.parse(System.getProperty("pub004.kafka.test-image",
                "apache/kafka@sha256:8f325fc00143fed78eabe00b033a86747078bb06edc21345d06651f77ae44f30"))
                .asCompatibleSubstituteFor("apache/kafka");
        try (var kafka = new KafkaContainer(image)) {
            kafka.start();
            var settings = Map.<String, Object>of("bootstrap.servers", kafka.getBootstrapServers());
            try (var admin = Admin.create(settings);
                    var producer = new KafkaProducer<>(settings, new ByteArraySerializer(), new ByteArraySerializer())) {
                admin.createTopics(List.of(new NewTopic(InventoryEvent.TOPIC, 3, (short) 1),
                                new NewTopic("partition-probe", 3, (short) 1)))
                        .all().get(15, TimeUnit.SECONDS);
                InventoryServiceBootstrapIT.withDatabase((url, runtime, migrator, adminPassword) -> {
                    try (var migrated = startInventory(url, runtime, migrator, kafka.getBootstrapServers(), false)) {
                        assertTrue(migrated.isActive());
                    }
                    try (var observer = DriverManager.getConnection(url, "postgres", adminPassword)) {
                        try (var sql = observer.createStatement()) {
                            sql.execute("INSERT INTO inventory_app.inventory_stock VALUES ('LAB-A', 10, now()), ('LAB-B', 10, now())");
                        }
                        try (var first = startInventory(url, runtime, migrator, kafka.getBootstrapServers(), true);
                                var second = startInventory(url, runtime, migrator, kafka.getBootstrapServers(), true)) {
                            Map<Integer, String> owners = new HashMap<>();
                            await(() -> {
                                try {
                                    var group = admin.describeConsumerGroups(List.of(GROUP)).all().get(5, TimeUnit.SECONDS)
                                            .get(GROUP);
                                    if (group.members().size() != 2) {
                                        return false;
                                    }
                                    Map<Integer, String> observed = new HashMap<>();
                                    for (var member : group.members()) {
                                        for (var partition : member.assignment().topicPartitions()) {
                                            if (InventoryEvent.TOPIC.equals(partition.topic())) {
                                                observed.put(partition.partition(), member.consumerId());
                                            }
                                        }
                                    }
                                    if (observed.size() == 3 && new HashSet<>(observed.values()).size() == 2) {
                                        owners.clear();
                                        owners.putAll(observed);
                                        return true;
                                    }
                                    return false;
                                } catch (Exception rebalancing) {
                                    return false;
                                }
                            }, "stable assignment of all three partitions to two consumers");
                            int partitionA = owners.keySet().stream().sorted().findFirst().orElseThrow();
                            int partitionB = owners.entrySet().stream().filter(entry -> !entry.getValue().equals(owners.get(partitionA)))
                                    .map(Map.Entry::getKey).findFirst().orElseThrow();
                            UUID aggregateA1 = keyForPartition(producer, partitionA);
                            UUID aggregateA2 = keyForPartition(producer, partitionA);
                            UUID aggregateB1 = keyForPartition(producer, partitionB);
                            UUID aggregateB2 = keyForPartition(producer, partitionB);
                            Instant createdA = Instant.now();
                            Message a1 = message(aggregateA1, "LAB-A", 1, createdA);
                            Message b1 = message(aggregateB1, "LAB-B", 1, createdA.plusMillis(1));
                            Message a2 = message(aggregateA2, "LAB-A", 1, createdA.plusMillis(2));
                            Message b2 = message(aggregateB2, "LAB-B", 1, createdA.plusMillis(3));

                            try (var locker = DriverManager.getConnection(url, "postgres", adminPassword)) {
                                locker.setAutoCommit(false);
                                try (var statement = locker.createStatement();
                                        var row = statement.executeQuery("SELECT pg_backend_pid()")) {
                                    assertTrue(row.next());
                                    int lockerPid = row.getInt(1);
                                    try (var lock = locker.createStatement()) {
                                        lock.execute("SELECT available_units FROM inventory_app.inventory_stock WHERE sku = 'LAB-A' FOR UPDATE");
                                    }

                                    var a1Metadata = publishDefault(producer, a1);
                                    var b1Metadata = publishDefault(producer, b1);
                                    var a2Metadata = publishDefault(producer, a2);
                                    var b2Metadata = publishDefault(producer, b2);
                                    assertEquals(partitionA, a1Metadata.partition());
                                    assertEquals(partitionA, a2Metadata.partition());
                                    assertEquals(partitionB, b1Metadata.partition());
                                    assertEquals(partitionB, b2Metadata.partition());
                                    assertTrue(a1Metadata.offset() < a2Metadata.offset());
                                    assertTrue(b1Metadata.offset() < b2Metadata.offset());
                                    assertTrue(a1.occurredAt().isBefore(b1.occurredAt()), "A is produced before B");

                                    TopicPartition tpA = new TopicPartition(InventoryEvent.TOPIC, partitionA);
                                    TopicPartition tpB = new TopicPartition(InventoryEvent.TOPIC, partitionB);
                                    await(() -> processed(observer, b1.eventId(), b2.eventId())
                                                    && committed(admin, tpB) >= b2Metadata.offset() + 1
                                                    && blockedOnInventory(observer, lockerPid),
                                            "B commits on the other consumer while A is blocked on PostgreSQL");
                                    var groupDuringBarrier = admin.describeConsumerGroups(List.of(GROUP)).all()
                                            .get(5, TimeUnit.SECONDS).get(GROUP);
                                    Map<Integer, String> ownersDuringBarrier = new HashMap<>();
                                    for (var member : groupDuringBarrier.members()) {
                                        for (var partition : member.assignment().topicPartitions()) {
                                            if (InventoryEvent.TOPIC.equals(partition.topic())) {
                                                ownersDuringBarrier.put(partition.partition(), member.consumerId());
                                            }
                                        }
                                    }
                                    assertEquals(owners, ownersDuringBarrier,
                                            "invalidate the run if a rebalance changes the barrier's partition owners");
                                    assertTrue(committed(admin, tpA) <= a1Metadata.offset(),
                                            "A's partition must not advance while its first transaction is blocked");

                                    locker.rollback();
                                    await(() -> committed(admin, tpA) >= a2Metadata.offset() + 1
                                                    && processed(observer, a1.eventId(), a2.eventId()),
                                            "A applies after the row lock is released");
                                    assertTrue(appliedAt(observer, b1.eventId()).isBefore(appliedAt(observer, a1.eventId())),
                                            "application order B then A differs from A then B creation order");
                                    assertEquals(8, stock(observer, "LAB-A"));
                                    assertEquals(8, stock(observer, "LAB-B"));

                                    Map<TopicPartition, List<Long>> readOffsets = inspectOffsets(
                                            kafka.getBootstrapServers(), Map.of(tpA, a1Metadata.offset(), tpB, b1Metadata.offset()));
                                    assertTrue(readOffsets.get(tpA).get(0) < readOffsets.get(tpA).get(1));
                                    assertTrue(readOffsets.get(tpB).get(0) < readOffsets.get(tpB).get(1));
                                }
                            }
                        }
                    }
                });
            }
        }
    }

    @Test
    void realBrokerOutageDuringCommitSyncPreservesEffectAcrossAmbiguousOutcome() throws Exception {
        var image = DockerImageName.parse(System.getProperty("pub004.kafka.test-image",
                "apache/kafka@sha256:8f325fc00143fed78eabe00b033a86747078bb06edc21345d06651f77ae44f30"))
                .asCompatibleSubstituteFor("apache/kafka");
        int kafkaHostPort = reserveHostPort();
        var kafka = new KafkaContainer(image);
        kafka.withCreateContainerCmdModifier(command -> {
            var singleKafkaBinding = new Ports(
                    new ExposedPort(9092), Ports.Binding.bindPort(kafkaHostPort));
            command.withHostConfig(command.getHostConfig().withPortBindings(singleKafkaBinding));
        });
        kafka.withEnv("KAFKA_LOG_DIRS", "/var/lib/kafka/data");
        try (kafka) {
            kafka.start();
            var storageAccess = kafka.execInContainer("sh", "-ec",
                    "test \"$(id -u)\" = 1000 && test \"$(id -g)\" = 1000 "
                            + "&& test -r /var/lib/kafka/data && test -w /var/lib/kafka/data "
                            + "&& id && stat -c '%u:%g %a %n' /var/lib/kafka/data");
            assertEquals(0, storageAccess.getExitCode(), storageAccess::getStderr);
            System.out.printf("P11 Kafka data access as appuser: %s%n", storageAccess.getStdout().trim());
            String stableBootstrap = kafka.getHost() + ":" + kafkaHostPort;
            var settings = Map.<String, Object>of("bootstrap.servers", stableBootstrap);
            try (var admin = Admin.create(settings);
                    var producer = new KafkaProducer<>(settings, new ByteArraySerializer(), new ByteArraySerializer())) {
                admin.createTopics(List.of(new NewTopic(InventoryEvent.TOPIC, 3, (short) 1)))
                        .all().get(15, TimeUnit.SECONDS);
                String clusterIdBefore = topicClusterId(admin);
                TopicIdentity topicBefore = topicIdentity(admin);
                assertBrokerSessionTimeoutRange(admin, 10_000);
                InventoryServiceBootstrapIT.withDatabase((url, runtime, migrator, adminPassword) -> {
                    try (var context = new SpringApplicationBuilder(InventoryServiceApplication.class).run(
                                    "--server.port=0", "--inventory.listener.enabled=false",
                                    "--spring.datasource.url=" + url, "--spring.datasource.password=" + runtime,
                                    "--spring.flyway.url=" + url, "--spring.flyway.password=" + migrator,
                                    "--spring.kafka.bootstrap-servers=" + stableBootstrap,
                                    "--spring.kafka.consumer.properties.default.api.timeout.ms=10000",
                                    "--spring.kafka.consumer.properties.request.timeout.ms=5000",
                                    "--spring.kafka.consumer.properties.session.timeout.ms=10000",
                                    "--spring.kafka.consumer.properties.heartbeat.interval.ms=3000");
                            var observer = DriverManager.getConnection(url, "postgres", adminPassword)) {
                        try (var sql = observer.createStatement()) {
                            sql.execute("INSERT INTO inventory_app.inventory_stock VALUES ('LAB-A', 10, now())");
                        }
                        var commitEntered = new CountDownLatch(1);
                        var releaseCommit = new CountDownLatch(1);
                        var fixtureTimedOut = new AtomicBoolean();
                        var delegatedCommitInvoked = new AtomicBoolean();
                        var delegatedCommitFailure = new AtomicReference<Throwable>();
                        var consumerFactory = context.getBean(DefaultKafkaConsumerFactory.class);
                        assertEquals("10000", String.valueOf(
                                        consumerFactory.getConfigurationProperties().get("session.timeout.ms")),
                                "P11 must use its fixture-only session timeout");
                        assertEquals("3000", String.valueOf(
                                        consumerFactory.getConfigurationProperties().get("heartbeat.interval.ms")),
                                "P11 heartbeat interval must be compatible with its session timeout");
                        addCommitGate(consumerFactory, commitEntered, releaseCommit,
                                fixtureTimedOut, delegatedCommitInvoked, delegatedCommitFailure);
                        var listener = context.getBean(KafkaListenerEndpointRegistry.class)
                                .getListenerContainer(InventoryListener.LISTENER_ID);
                        Message first = message(2);
                        Message second = message(3);
                        assertEquals(0, publish(producer, first));
                        assertEquals(1, publish(producer, second));
                        listener.start();
                        assertTrue(commitEntered.await(20, TimeUnit.SECONDS),
                                "consumer reached the real commitSync boundary after the SQL transaction");
                        assertEquals(1, committed(admin), "the earlier record is already confirmed");
                        assertState(observer, 5, 2);

                        var docker = DockerClientFactory.instance().client();
                        String containerId = kafka.getContainerId();
                        String expectedImageId = System.getProperty("pub004.kafka.expected-image-id");
                        KafkaContainerIdentity identityBefore = inspectKafkaContainer(
                                docker, containerId, kafkaHostPort, expectedImageId, "running");
                        String endpointBefore = inspectActiveKafkaEndpoint(docker, containerId, kafkaHostPort);
                        System.out.printf("P11 Kafka effective endpoint before stop=%s%n", endpointBefore);
                        boolean brokerStopped = false;
                        try {
                            // Allow a controlled broker shutdown so the same persisted log can recover cleanly.
                            docker.stopContainerCmd(containerId).withTimeout(30).exec();
                            brokerStopped = true;
                            await(() -> "exited".equals(
                                            docker.inspectContainerCmd(containerId).exec().getState().getStatus()),
                                    "the same Kafka container to stop without removing its storage",
                                    Duration.ofSeconds(20));
                            KafkaContainerIdentity identityStopped = inspectKafkaContainer(
                                    docker, containerId, kafkaHostPort, expectedImageId, "exited");
                            assertEquals(identityBefore, identityStopped,
                                    "the stopped broker must retain its container, image, port configuration and data mount");
                            releaseCommit.countDown();
                            await(() -> fixtureTimedOut.get() || delegatedCommitFailure.get() != null,
                                    "the delegated commitSync result or an explicit fixture timeout",
                                    Duration.ofSeconds(20));
                            assertFalse(fixtureTimedOut.get(),
                                    "the fixture latch must not be reported as a Kafka commit failure");
                            assertTrue(delegatedCommitInvoked.get(),
                                    "the real Kafka Consumer.commitSync method must be invoked");
                            Throwable kafkaFailure = delegatedCommitFailure.get();
                            assertNotNull(kafkaFailure, "Kafka commitSync must return its real client exception");
                            System.out.printf("P11 delegated Kafka commitSync failure: %s: %s%n",
                                    kafkaFailure.getClass().getName(), kafkaFailure.getMessage());
                            await(() -> !listener.isRunning(), "the inventory listener to fail-stop");
                            var listenerStopped = new CountDownLatch(1);
                            listener.stop(listenerStopped::countDown);
                            assertTrue(listenerStopped.await(20, TimeUnit.SECONDS),
                                    "the consumer must finish stopping before it is restarted");
                            assertFalse(listener.isRunning(), "the old consumer must be fully stopped");

                            try {
                                docker.startContainerCmd(containerId).exec();
                                brokerStopped = false;
                                await(() -> "running".equals(
                                                docker.inspectContainerCmd(containerId).exec().getState().getStatus()),
                                        "the same Kafka container process to restart", Duration.ofSeconds(20));
                                KafkaContainerIdentity identityAfterStart = inspectKafkaContainer(
                                        docker, containerId, kafkaHostPort, expectedImageId, "running");
                                assertEquals(identityBefore, identityAfterStart,
                                        "the restart must retain the same container, image, port configuration and storage mount");
                                String endpointAfter = inspectActiveKafkaEndpoint(docker, containerId, kafkaHostPort);
                                assertEquals(endpointBefore, endpointAfter,
                                        "the effective Kafka endpoint must remain stable across stop/start");
                                var recoverySettings = Map.<String, Object>of(
                                        "bootstrap.servers", stableBootstrap,
                                        "request.timeout.ms", 1_000,
                                        "default.api.timeout.ms", 2_000);
                                try (var recoveredAdmin = Admin.create(recoverySettings)) {
                                    awaitKafkaAdmin(recoveredAdmin, Duration.ofSeconds(120));
                                    String recoveredClusterId = recoveredAdmin.describeCluster().clusterId()
                                            .get(10, TimeUnit.SECONDS);
                                    assertEquals(clusterIdBefore, recoveredClusterId,
                                            "the Kafka cluster identity must survive the same-container restart");
                                    assertEquals(topicBefore, topicIdentity(recoveredAdmin),
                                            "the topic ID, partitions, leaders and replicas must survive the restart");
                                    long recoveredOffset = committed(recoveredAdmin);
                                    assertEquals(1, recoveredOffset,
                                            "the group offset must remain N while the broker is stopped");
                                    listener.start();
                                    await(() -> committed(recoveredAdmin) == 2,
                                            "the same topic/partition/offset N and eventId to be redelivered and confirmed",
                                            Duration.ofSeconds(45));
                                    assertState(observer, 5, 2);
                                    assertOutcome(observer, second.eventId(), "APPLIED", 1);
                                }
                            } catch (Exception | AssertionError recoveryFailure) {
                                captureKafkaLogTail(docker, containerId, recoveryFailure);
                                throw recoveryFailure;
                            }
                        } finally {
                            releaseCommit.countDown();
                            if (brokerStopped) {
                                docker.startContainerCmd(containerId).exec();
                            }
                        }
                    }
                });
            }
        }
    }

    private static void runConcurrentPair(
            String url, String adminPassword, InventoryOrders orders, Message message, boolean firstRollsBack)
            throws Exception {
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try (var lock = DriverManager.getConnection(url, "postgres", adminPassword);
                var sql = lock.createStatement()) {
            sql.execute("SELECT pg_advisory_lock(18123456)");
            Future<InventoryOrders.Outcome> first = workers.submit(() -> apply(orders, message));
            // Do not submit the second transaction until pg_stat_activity proves the first reached the barrier.
            int firstPid = awaitBlockedBackend(lock, """
                    SELECT pid FROM pg_stat_activity
                    WHERE datname = current_database() AND usename = 'inventory_runtime'
                      AND wait_event_type = 'Lock' AND wait_event = 'advisory'
                      AND query LIKE '%processed_order_events%'
                    ORDER BY pid LIMIT 1
                    """);
            Future<InventoryOrders.Outcome> second = workers.submit(() -> apply(orders, message));
            int secondPid = awaitBlockedBackend(lock, """
                    SELECT pid FROM pg_stat_activity
                    WHERE datname = current_database() AND usename = 'inventory_runtime'
                      AND pid <> %d AND %d = ANY(pg_blocking_pids(pid))
                    ORDER BY pid LIMIT 1
                    """.formatted(firstPid, firstPid));
            assertTrue(firstPid != secondPid, "a second database session must overlap the first transaction");
            sql.execute("SELECT pg_advisory_unlock(18123456)");

            if (firstRollsBack) {
                ExecutionException failure = assertThrows(ExecutionException.class, () -> first.get(10, TimeUnit.SECONDS));
                assertTrue(failure.getCause() instanceof InventoryFailure);
                assertEquals(InventoryFailure.Code.DATABASE_PERMANENT, ((InventoryFailure) failure.getCause()).code());
                assertEquals(InventoryOrders.Outcome.APPLIED, second.get(10, TimeUnit.SECONDS));
            } else {
                assertEquals(InventoryOrders.Outcome.APPLIED, first.get(10, TimeUnit.SECONDS));
                assertEquals(InventoryOrders.Outcome.DUPLICATE, second.get(10, TimeUnit.SECONDS));
            }
        } finally {
            workers.shutdownNow();
            workers.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private static int awaitBlockedBackend(Connection observer, String query) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        do {
            try (var statement = observer.createStatement(); var rows = statement.executeQuery(query)) {
                if (rows.next()) {
                    return rows.getInt(1);
                }
            }
            Thread.sleep(25);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("No overlapping PostgreSQL lock wait was observed.");
    }

    private static ConfigurableApplicationContext startInventory(
            String url, String runtime, String migrator, String bootstrap, boolean listenerEnabled) {
        return new SpringApplicationBuilder(InventoryServiceApplication.class).run(
                "--server.port=0", "--inventory.listener.enabled=" + listenerEnabled,
                "--spring.datasource.url=" + url, "--spring.datasource.password=" + runtime,
                "--spring.flyway.url=" + url, "--spring.flyway.password=" + migrator,
                "--spring.kafka.bootstrap-servers=" + bootstrap,
                "--spring.kafka.consumer.group-id=" + GROUP);
    }

    private static UUID keyForPartition(KafkaProducer<byte[], byte[]> producer, int target) throws Exception {
        for (int attempt = 0; attempt < 500; attempt++) {
            UUID key = UUID.randomUUID();
            var metadata = producer.send(new ProducerRecord<>("partition-probe",
                            key.toString().getBytes(StandardCharsets.US_ASCII), new byte[]{1}))
                    .get(10, TimeUnit.SECONDS);
            if (metadata.partition() == target) {
                return key;
            }
        }
        throw new AssertionError("Could not find a key for partition " + target);
    }

    private static KafkaProducerRecord publishDefault(KafkaProducer<byte[], byte[]> producer, Message message)
            throws Exception {
        var metadata = producer.send(new ProducerRecord<>(InventoryEvent.TOPIC,
                        message.keyBytes(), message.valueBytes()))
                .get(10, TimeUnit.SECONDS);
        return new KafkaProducerRecord(metadata.partition(), metadata.offset());
    }

    private static Map<TopicPartition, List<Long>> inspectOffsets(
            String bootstrap, Map<TopicPartition, Long> startOffsets) throws Exception {
        Map<TopicPartition, List<Long>> observed = new HashMap<>();
        startOffsets.keySet().forEach(partition -> observed.put(partition, new ArrayList<>()));
        try (var inspector = new KafkaConsumer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap, "group.id", "inventory-log-inspector-" + UUID.randomUUID(),
                "enable.auto.commit", false), new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            inspector.assign(startOffsets.keySet());
            startOffsets.forEach(inspector::seek);
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (observed.values().stream().mapToInt(List::size).sum() < 4 && System.nanoTime() < deadline) {
                for (var record : inspector.poll(Duration.ofMillis(200))) {
                    List<Long> offsets = observed.get(new TopicPartition(record.topic(), record.partition()));
                    if (offsets != null && offsets.size() < 2) {
                        offsets.add(record.offset());
                    }
                }
            }
        }
        if (observed.values().stream().anyMatch(offsets -> offsets.size() != 2)) {
            throw new AssertionError("Log inspector did not read two records in each exercised partition: " + observed);
        }
        return observed;
    }

    private static boolean processed(Connection db, UUID first, UUID second) throws Exception {
        try (var sql = db.prepareStatement("""
                SELECT count(*) FROM inventory_app.processed_order_events WHERE event_id IN (?, ?)
                """)) {
            sql.setObject(1, first);
            sql.setObject(2, second);
            try (var row = sql.executeQuery()) {
                return row.next() && row.getInt(1) == 2;
            }
        }
    }

    private static boolean blockedOnInventory(Connection db, int blockerPid) throws Exception {
        try (var sql = db.prepareStatement("""
                SELECT count(*) FROM pg_stat_activity
                WHERE datname = current_database() AND usename = 'inventory_runtime'
                  AND wait_event_type = 'Lock' AND query LIKE '%inventory_stock%'
                  AND ? = ANY(pg_blocking_pids(pid))
                """)) {
            sql.setInt(1, blockerPid);
            try (var row = sql.executeQuery()) {
                return row.next() && row.getInt(1) > 0;
            }
        }
    }

    private static long committed(Admin admin, TopicPartition partition) throws Exception {
        var offsets = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata()
                .get(5, TimeUnit.SECONDS);
        return offsets.containsKey(partition) ? offsets.get(partition).offset() : -1;
    }

    private static Instant appliedAt(Connection db, UUID eventId) throws Exception {
        try (var sql = db.prepareStatement("""
                SELECT processed_at FROM inventory_app.processed_order_events WHERE event_id = ?
                """)) {
            sql.setObject(1, eventId);
            try (var row = sql.executeQuery()) {
                assertTrue(row.next());
                return row.getObject(1, java.time.OffsetDateTime.class).toInstant();
            }
        }
    }

    private static int stock(Connection db, String sku) throws Exception {
        try (var sql = db.prepareStatement("SELECT available_units FROM inventory_app.inventory_stock WHERE sku = ?")) {
            sql.setString(1, sku);
            try (var row = sql.executeQuery()) {
                assertTrue(row.next());
                return row.getInt(1);
            }
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static void addOffsetFault(DefaultKafkaConsumerFactory factory, AtomicBoolean injected) {
        factory.addPostProcessor(consumer -> (Consumer) Proxy.newProxyInstance(
                Consumer.class.getClassLoader(), new Class<?>[]{Consumer.class}, (proxy, method, args) -> {
                    if (method.getName().equals("commitSync") && args != null && args.length == 2
                            && args[0] instanceof Map<?, ?> offsets
                            && offsets.get(PARTITION) instanceof OffsetAndMetadata offset && offset.offset() == 2
                            && injected.compareAndSet(false, true)) {
                        throw new TimeoutException("Fixture: stopped after SQL commit, before sending the offset");
                    }
                    try {
                        return method.invoke(consumer, args);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                }));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static void addCommitGate(
            DefaultKafkaConsumerFactory factory, CountDownLatch entered, CountDownLatch release,
            AtomicBoolean fixtureTimedOut, AtomicBoolean delegatedInvoked,
            AtomicReference<Throwable> delegatedFailure) {
        factory.addPostProcessor(consumer -> (Consumer) Proxy.newProxyInstance(
                Consumer.class.getClassLoader(), new Class<?>[]{Consumer.class}, (proxy, method, args) -> {
                    if (method.getName().equals("commitSync") && args != null && args.length == 2
                            && args[0] instanceof Map<?, ?> offsets
                            && offsets.get(PARTITION) instanceof OffsetAndMetadata offset && offset.offset() == 2
                            && entered.getCount() != 0) {
                        entered.countDown();
                        if (!release.await(60, TimeUnit.SECONDS)) {
                            fixtureTimedOut.set(true);
                            throw new IllegalStateException("fixture timed out before the real commitSync call");
                        }
                        delegatedInvoked.set(true);
                        try {
                            return method.invoke(consumer, args);
                        } catch (InvocationTargetException failure) {
                            delegatedFailure.set(failure.getCause());
                            throw failure.getCause();
                        }
                    }
                    try {
                        return method.invoke(consumer, args);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                }));
    }

    private static void verifyRollback(Connection db, InventoryOrders orders) throws Exception {
        Message failed = message(1);
        try (var sql = db.createStatement()) {
            sql.execute("CREATE SEQUENCE inventory_app.test_rollback_witness");
            sql.execute("""
                    CREATE FUNCTION inventory_app.test_reject_finalization() RETURNS trigger
                    LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
                    BEGIN
                        IF OLD.outcome = 'PROCESSING' AND EXISTS (
                            SELECT 1 FROM inventory_app.inventory_stock WHERE sku = 'LAB-A' AND available_units = 4
                        ) THEN
                            PERFORM nextval('inventory_app.test_rollback_witness');
                        END IF;
                        RAISE EXCEPTION USING ERRCODE = '23514', MESSAGE = 'test-only finalization failure';
                    END;
                    $$
                    """);
            sql.execute("""
                    CREATE TRIGGER test_reject_finalization BEFORE UPDATE ON inventory_app.processed_order_events
                    FOR EACH ROW WHEN (NEW.event_id = '%s'::uuid)
                    EXECUTE FUNCTION inventory_app.test_reject_finalization()
                    """.formatted(failed.eventId()));
        }
        assertThrows(InventoryFailure.class, () -> apply(orders, failed));
        try (var sql = db.createStatement();
                var row = sql.executeQuery("SELECT is_called FROM inventory_app.test_rollback_witness")) {
            assertTrue(row.next() && row.getBoolean(1), "The fixture saw stock and provisional marker in one transaction");
        }
        try (var sql = db.prepareStatement("SELECT count(*) FROM inventory_app.processed_order_events WHERE event_id = ?")) {
            sql.setObject(1, failed.eventId());
            try (var row = sql.executeQuery()) {
                assertTrue(row.next());
                assertEquals(0, row.getInt(1));
            }
        }
        assertState(db, 5, 2);
    }

    private static InventoryOrders.Outcome apply(InventoryOrders orders, Message message) {
        var record = new ConsumerRecord<>(InventoryEvent.TOPIC, 0, 42, message.keyBytes(), message.valueBytes());
        return orders.apply(InventoryEvent.parse(record), record);
    }

    private static Message message(int quantity) {
        UUID event = UUID.randomUUID();
        UUID aggregate = UUID.randomUUID();
        Instant occurredAt = Instant.parse("2026-12-06T12:30:00Z");
        return new Message(event, aggregate, """
                {"eventId":"%s","eventType":"OrderCreated","eventVersion":1,"aggregateId":"%s",
                 "correlationId":"%s","occurredAt":"%s",
                 "payload":{"items":[{"sku":"LAB-A","quantity":%d}]}}
                """.formatted(event, aggregate, UUID.randomUUID(), occurredAt, quantity), occurredAt);
    }

    private static Message message(UUID aggregateId, String sku, int quantity, Instant occurredAt) {
        UUID eventId = UUID.randomUUID();
        return new Message(eventId, aggregateId, """
                {"eventId":"%s","eventType":"OrderCreated","eventVersion":1,"aggregateId":"%s",
                 "correlationId":"%s","occurredAt":"%s",
                 "payload":{"items":[{"sku":"%s","quantity":%d}]}}
                """.formatted(eventId, aggregateId, UUID.randomUUID(), occurredAt, sku, quantity), occurredAt);
    }

    private static long publish(KafkaProducer<byte[], byte[]> producer, Message message) throws Exception {
        return producer.send(new ProducerRecord<>(InventoryEvent.TOPIC, 0, message.keyBytes(), message.valueBytes()))
                .get(10, TimeUnit.SECONDS).offset();
    }

    private static long committed(Admin admin) throws Exception {
        var offsets = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
        return offsets.containsKey(PARTITION) ? offsets.get(PARTITION).offset() : -1;
    }

    private static KafkaContainerIdentity inspectKafkaContainer(
            com.github.dockerjava.api.DockerClient docker, String containerId, int expectedHostPort,
            String expectedImageId, String expectedStatus) {
        var inspect = docker.inspectContainerCmd(containerId).exec();
        assertEquals(containerId, inspect.getId(), "P11 must reuse the same Kafka container");
        assertEquals(expectedStatus, inspect.getState().getStatus(), "Kafka container state from fresh Docker inspect");
        if (expectedImageId != null) {
            assertEquals(expectedImageId, inspect.getImageId(), "P11 must keep the Kafka image scanned by this run");
        }
        var portBindings = inspect.getHostConfig().getPortBindings();
        var kafkaBindings = portBindings == null ? null : portBindings.getBindings().get(new ExposedPort(9092));
        assertNotNull(kafkaBindings, "HostConfig must retain one explicit Kafka host-port binding");
        assertEquals(1, kafkaBindings.length, "HostConfig must contain exactly one Kafka host-port binding");
        assertEquals(Integer.toString(expectedHostPort), kafkaBindings[0].getHostPortSpec(),
                "HostConfig must preserve the configured Kafka host port");
        String portConfiguration = Arrays.stream(kafkaBindings)
                .map(binding -> binding.getHostIp() + ":" + binding.getHostPortSpec())
                .sorted()
                .reduce((left, right) -> left + "," + right)
                .orElse("<none>");
        var dataMount = inspect.getMounts().stream()
                .filter(item -> "/var/lib/kafka/data".equals(item.getDestination().getPath()))
                .findFirst().orElse(null);
        assertNotNull(dataMount, "Docker inspect must show persistent Kafka log storage");
        assertNotNull(dataMount.getName(),
                "Kafka must use its Docker-managed image volume instead of a host bind mount");
        assertFalse(dataMount.getName().isBlank(), "Docker must report the managed volume name");
        String mount = dataMount.getSource() + "->" + dataMount.getDestination().getPath();
        var identity = new KafkaContainerIdentity(
                inspect.getId(), inspect.getImageId(), portConfiguration, mount);
        System.out.printf("P11 Kafka persistent inspect state=%s container=%s image=%s portConfig=%s data=%s%n",
                expectedStatus, identity.containerId(), identity.imageId(), identity.portConfiguration(), identity.dataMount());
        return identity;
    }

    private static String inspectActiveKafkaEndpoint(
            com.github.dockerjava.api.DockerClient docker, String containerId, int expectedHostPort) {
        var inspect = docker.inspectContainerCmd(containerId).exec();
        assertEquals("running", inspect.getState().getStatus(), "Kafka endpoint is inspected only while running");
        var activeBindings = inspect.getNetworkSettings().getPorts().getBindings();
        var bindings = activeBindings == null ? null : activeBindings.get(new ExposedPort(9092));
        assertNotNull(bindings, "Docker inspect must report the Kafka port publication");
        assertTrue(bindings.length > 0, "Kafka must retain at least one published endpoint");
        assertTrue(Arrays.stream(bindings)
                        .allMatch(binding -> Integer.toString(expectedHostPort).equals(binding.getHostPortSpec())),
                "Every host-address binding must retain Kafka's original published port");
        String endpoint = Arrays.stream(bindings)
                .map(binding -> binding.getHostIp() + ":" + binding.getHostPortSpec())
                .sorted()
                .reduce((left, right) -> left + "," + right)
                .orElseThrow();
        System.out.printf("P11 Kafka active endpoint container=%s endpoint=%s%n", containerId, endpoint);
        return endpoint;
    }

    private static void awaitKafkaAdmin(Admin admin, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        Throwable lastFailure = null;
        while (System.nanoTime() < deadline) {
            try {
                admin.describeCluster().clusterId().get(2, TimeUnit.SECONDS);
                return;
            } catch (Exception unavailable) {
                lastFailure = unavailable;
                Thread.sleep(250);
            }
        }
        throw new AssertionError("Kafka Admin did not become available within " + timeout, lastFailure);
    }

    private static int reserveHostPort() throws IOException {
        try (var socket = new ServerSocket()) {
            socket.setReuseAddress(false);
            socket.bind(new InetSocketAddress("127.0.0.1", 0));
            return socket.getLocalPort();
        }
    }

    private static String topicClusterId(Admin admin) throws Exception {
        return admin.describeCluster().clusterId().get(10, TimeUnit.SECONDS);
    }

    private static void assertBrokerSessionTimeoutRange(Admin admin, int requestedSessionTimeout) throws Exception {
        int brokerId = admin.describeCluster().nodes().get(10, TimeUnit.SECONDS).iterator().next().id();
        var resource = new ConfigResource(ConfigResource.Type.BROKER, Integer.toString(brokerId));
        Config brokerConfig = admin.describeConfigs(List.of(resource)).all().get(10, TimeUnit.SECONDS).get(resource);
        assertNotNull(brokerConfig, "Kafka broker configuration must be inspectable");
        int minimum = Integer.parseInt(brokerConfig.get("group.min.session.timeout.ms").value());
        int maximum = Integer.parseInt(brokerConfig.get("group.max.session.timeout.ms").value());
        assertTrue(requestedSessionTimeout >= minimum && requestedSessionTimeout <= maximum,
                () -> "P11 session timeout " + requestedSessionTimeout
                        + " must be within broker bounds [" + minimum + ", " + maximum + "]");
        assertTrue(3_000 <= requestedSessionTimeout / 3,
                "P11 heartbeat interval must not exceed one third of the fixture session timeout");
        System.out.printf("P11 Kafka broker session timeout bounds=[%d,%d], fixture session=%d, heartbeat=3000ms%n",
                minimum, maximum, requestedSessionTimeout);
    }

    private static TopicIdentity topicIdentity(Admin admin) throws Exception {
        var topic = admin.describeTopics(List.of(InventoryEvent.TOPIC)).allTopicNames()
                .get(10, TimeUnit.SECONDS).get(InventoryEvent.TOPIC);
        List<String> partitions = topic.partitions().stream()
                .map(partition -> partition.partition() + ":" + partition.leader().id() + ":"
                        + partition.replicas().stream().map(node -> Integer.toString(node.id())).sorted().toList())
                .toList();
        return new TopicIdentity(topic.topicId(), partitions);
    }

    private static void captureKafkaLogTail(
            com.github.dockerjava.api.DockerClient docker, String containerId, Throwable testFailure) {
        var tail = new StringBuilder();
        try {
            docker.logContainerCmd(containerId).withStdOut(true).withStdErr(true).withTail(150)
                    .exec(new ResultCallback.Adapter<Frame>() {
                        @Override
                        public void onNext(Frame frame) {
                            tail.append(new String(frame.getPayload(), StandardCharsets.UTF_8));
                        }
                    }).awaitCompletion(10, TimeUnit.SECONDS);
            System.err.printf("P11 Kafka broker log tail after recovery failure (%s):%n%s%n",
                    testFailure, tail);
        } catch (Exception logFailure) {
            System.err.printf("P11 could not collect Kafka broker logs after %s: %s%n",
                    testFailure, logFailure);
        }
    }

    private static void assertState(Connection db, int stock, int markers) throws Exception {
        try (var sql = db.createStatement();
                var row = sql.executeQuery("""
                        SELECT (SELECT available_units FROM inventory_app.inventory_stock WHERE sku = 'LAB-A'),
                               (SELECT count(*) FROM inventory_app.processed_order_events)
                        """)) {
            assertTrue(row.next());
            assertEquals(stock, row.getInt(1));
            assertEquals(markers, row.getInt(2));
        }
    }

    private static void assertOutcome(Connection db, UUID eventId, String outcome, long firstOffset) throws Exception {
        try (var sql = db.prepareStatement("""
                SELECT outcome, first_offset FROM inventory_app.processed_order_events WHERE event_id = ?
                """)) {
            sql.setObject(1, eventId);
            try (var row = sql.executeQuery()) {
                assertTrue(row.next());
                assertEquals(outcome, row.getString(1));
                assertEquals(firstOffset, row.getLong(2));
            }
        }
    }

    private static void await(Condition ready, String description) throws Exception {
        await(ready, description, Duration.ofSeconds(25));
    }

    private static void await(Condition ready, String description, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        do {
            if (ready.get()) {
                return;
            }
            Thread.sleep(100);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("Timed out after " + timeout.toSeconds() + "s waiting for " + description);
    }

    @FunctionalInterface
    interface Condition {
        boolean get() throws Exception;
    }

    private record KafkaContainerIdentity(String containerId, String imageId, String portConfiguration,
                                          String dataMount) { }

    private record TopicIdentity(org.apache.kafka.common.Uuid topicId, List<String> partitions) { }

    record Message(UUID eventId, UUID aggregateId, String value, Instant occurredAt) {
        Message(UUID eventId, UUID aggregateId, String value) {
            this(eventId, aggregateId, value, Instant.parse("2026-12-06T12:30:00Z"));
        }
        byte[] keyBytes() { return aggregateId.toString().getBytes(StandardCharsets.US_ASCII); }
        byte[] valueBytes() { return value.getBytes(StandardCharsets.UTF_8); }
    }

    record KafkaProducerRecord(int partition, long offset) {}
}
