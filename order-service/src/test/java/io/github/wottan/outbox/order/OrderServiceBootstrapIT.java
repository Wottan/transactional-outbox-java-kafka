package io.github.wottan.outbox.order;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.UUID;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import tools.jackson.databind.json.JsonMapper;

class OrderServiceBootstrapIT {

    private static final DockerImageName POSTGRES = DockerImageName.parse(System.getProperty(
            "pub004.postgres.test-image",
            "postgres@sha256:ce81150802644ddfac1db4da9e63be6f2a3818aa6ee98a7a28838aeea65dc37a"))
            .asCompatibleSubstituteFor("postgres");

    @Test
    void startsAgainstAnEmptyIsolatedDatabaseAndValidatesOnSecondStart() throws Exception {
        withDatabase((ownUrl, runtimePassword, migratorPassword, adminPassword) -> {
            verifyStartup(ownUrl, runtimePassword, migratorPassword);
            verifyStartup(ownUrl, runtimePassword, migratorPassword);
        });
    }

    static void withDatabase(DatabaseScenario scenario) throws Exception {
        String runtimePassword = UUID.randomUUID().toString();
        String migratorPassword = UUID.randomUUID().toString();
        String adminPassword = UUID.randomUUID().toString();
        Path bootstrap = Path.of("..", "infra", "bootstrap", "postgres").toAbsolutePath().normalize();

        try (PostgreSQLContainer postgres = new PostgreSQLContainer(POSTGRES)
                .withDatabaseName("postgres")
                .withUsername("postgres")
                .withPassword(adminPassword)
                .withCopyFileToContainer(
                        MountableFile.forHostPath(bootstrap.resolve("bootstrap.sh")), "/bootstrap/bootstrap.sh")
                .withCopyFileToContainer(
                        MountableFile.forHostPath(bootstrap.resolve("provision.sql")), "/bootstrap/provision.sql")
                .withEnv("PGHOST", "127.0.0.1")
                .withEnv("PGUSER", "postgres")
                .withEnv("PGPASSWORD", adminPassword)
                .withEnv("ORDERS_DB_RUNTIME_PASSWORD", runtimePassword)
                .withEnv("ORDERS_DB_MIGRATOR_PASSWORD", migratorPassword)
                .withEnv("INVENTORY_DB_RUNTIME_PASSWORD", UUID.randomUUID().toString())
                .withEnv("INVENTORY_DB_MIGRATOR_PASSWORD", UUID.randomUUID().toString())) {
            postgres.start();
            var bootstrapResult = postgres.execInContainer("sh", "/bootstrap/bootstrap.sh");
            assertEquals(0, bootstrapResult.getExitCode(), bootstrapResult::getStderr);
            assertTrue(bootstrapResult.getStdout().contains("PostgreSQL databases and login isolation verified."));

            String connectionPrefix = postgres.getJdbcUrl().substring(0, postgres.getJdbcUrl().lastIndexOf('/') + 1);
            String ownUrl = connectionPrefix + "orders_db";
            assertDatabaseConnectionDenied(connectionPrefix + "inventory_db", "orders_runtime", runtimePassword);
            assertDatabaseConnectionDenied(connectionPrefix + "postgres", "orders_migrator", migratorPassword);

            scenario.run(ownUrl, runtimePassword, migratorPassword, adminPassword);
        }
    }

    @FunctionalInterface
    interface DatabaseScenario {
        void run(String url, String runtimePassword, String migratorPassword, String adminPassword) throws Exception;
    }

    static ConfigurableApplicationContext start(String url, String runtimePassword, String migratorPassword) {
        return new SpringApplicationBuilder(OrderServiceApplication.class).run(
                "--server.port=0",
                "--spring.datasource.url=" + url,
                "--spring.datasource.password=" + runtimePassword,
                "--spring.flyway.url=" + url,
                "--spring.flyway.password=" + migratorPassword,
                "--spring.kafka.bootstrap-servers=127.0.0.1:1");
    }

    private static void verifyStartup(String url, String runtimePassword, String migratorPassword) throws Exception {
        try (var context = start(url, runtimePassword, migratorPassword);
                var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()) {
            int port = ((WebServerApplicationContext) context).getWebServer().getPort();
            URI health = URI.create("http://127.0.0.1:" + port + "/actuator/health");
            HttpRequest request = HttpRequest.newBuilder(health).timeout(Duration.ofSeconds(5)).build();
            var response = http.send(request, HttpResponse.BodyHandlers.ofString());
            assertEquals(200, response.statusCode());
            var healthBody = JsonMapper.builder().build().readTree(response.body());
            assertEquals("UP", healthBody.path("status").asString());
            assertFalse(healthBody.has("details"));
            assertFalse(healthBody.has("components"));

            var origin = HttpRequest.newBuilder(health)
                    .timeout(Duration.ofSeconds(5))
                    .header("Origin", "null")
                    .build();
            assertEquals(403, http.send(origin, HttpResponse.BodyHandlers.discarding()).statusCode());

            try (var connection = context.getBean(DataSource.class).getConnection();
                    var statement = connection.createStatement();
                    var result = statement.executeQuery("SELECT current_user, current_database()")) {
                assertTrue(result.next());
                assertEquals("orders_runtime", result.getString(1));
                assertEquals("orders_db", result.getString(2));
            }

            try (var connection = DriverManager.getConnection(url, "orders_migrator", migratorPassword);
                    var statement = connection.createStatement();
                    var result = statement.executeQuery(
                            "SELECT version, success FROM orders_app.flyway_schema_history WHERE version = '1'")) {
                assertTrue(result.next());
                assertTrue(result.getBoolean("success"));
                assertFalse(result.next());
            }
        }
    }

    private static void assertDatabaseConnectionDenied(String url, String username, String password) {
        SQLException rejection = assertThrows(SQLException.class, () -> {
            try (var connection = DriverManager.getConnection(url, username, password)) {
                assertFalse(connection.isClosed());
            }
        });
        assertEquals("42501", rejection.getSQLState());
    }
}
