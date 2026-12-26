package com.example.orderpipeline.e2e;

import com.example.orderpipeline.events.testing.PipelineContainers;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/**
 * The whole system under test: shared Kafka and PostgreSQL containers plus the three services as separate
 * processes. Started once per test JVM; tests may kill and restart individual services, and
 * {@link #ensureAllRunning()} brings back whatever a previous test left down.
 */
final class Pipeline {

    private static Pipeline instance;

    final ServiceProcess order;
    final ServiceProcess payment;
    final ServiceProcess notification;
    final JdbcTemplate orderDb;
    final JdbcTemplate paymentDb;
    final JdbcTemplate notificationDb;

    private Pipeline() {
        createDatabases("orders", "payments", "notifications");
        var servicesDir = Path.of(System.getProperty("e2e.services.dir")).normalize();
        var version = System.getProperty("e2e.version");
        var logDir = Path.of(System.getProperty("e2e.logs.dir"));
        // Short backoff so a dead-lettered message does not take half a minute; production defaults live in
        // RetryProperties.
        var fastRetries = List.of(
                "--pipeline.kafka.retry.max-retries=2",
                "--pipeline.kafka.retry.initial-interval-ms=200",
                "--pipeline.kafka.retry.max-interval-ms=1000");

        order = new ServiceProcess("order-service", jar(servicesDir, "order-service", version), logDir,
                environmentFor("orders", Map.of()), fastRetries);
        payment = new ServiceProcess("payment-service", jar(servicesDir, "payment-service", version), logDir,
                environmentFor("payments", Map.of("PAYMENT_FAILURE_RATE", "0.3")), fastRetries);
        notification = new ServiceProcess("notification-service",
                jar(servicesDir, "notification-service", version), logDir,
                environmentFor("notifications", Map.of()), fastRetries);

        orderDb = jdbcFor("orders");
        paymentDb = jdbcFor("payments");
        notificationDb = jdbcFor("notifications");

        // Failed tests must not leave orphaned JVMs behind.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            order.kill();
            payment.kill();
            notification.kill();
        }));
    }

    static synchronized Pipeline get() {
        if (instance == null) {
            instance = new Pipeline();
        }
        return instance;
    }

    /** Starts every service that is not running, in parallel. */
    void ensureAllRunning() {
        var starts = List.of(order, payment, notification).stream()
                .filter(service -> !service.isRunning())
                .map(service -> CompletableFuture.runAsync(service::start))
                .toList();
        starts.forEach(CompletableFuture::join);
    }

    private static Path jar(Path servicesDir, String service, String version) {
        return servicesDir.resolve(service).resolve("target").resolve(service + "-" + version + ".jar");
    }

    private static Map<String, String> environmentFor(String database, Map<String, String> extra) {
        var environment = new HashMap<>(Map.of(
                "DB_URL", jdbcUrl(database),
                "DB_USER", PipelineContainers.POSTGRES.getUsername(),
                "DB_PASSWORD", PipelineContainers.POSTGRES.getPassword(),
                "KAFKA_BOOTSTRAP_SERVERS", PipelineContainers.KAFKA.getBootstrapServers(),
                "OUTBOX_POLL_INTERVAL_MS", "200"));
        environment.putAll(extra);
        return environment;
    }

    private static String jdbcUrl(String database) {
        var postgres = PipelineContainers.POSTGRES;
        return "jdbc:postgresql://" + postgres.getHost() + ":" + postgres.getMappedPort(5432) + "/" + database;
    }

    private static JdbcTemplate jdbcFor(String database) {
        var postgres = PipelineContainers.POSTGRES;
        return new JdbcTemplate(new DriverManagerDataSource(jdbcUrl(database), postgres.getUsername(),
                postgres.getPassword()));
    }

    private static void createDatabases(String... names) {
        var postgres = PipelineContainers.POSTGRES;
        try (var connection = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(),
                postgres.getPassword()); var statement = connection.createStatement()) {
            for (var name : names) {
                statement.execute("CREATE DATABASE " + name);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot create databases", e);
        }
    }
}
