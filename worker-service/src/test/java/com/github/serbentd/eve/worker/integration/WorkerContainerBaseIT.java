package com.github.serbentd.eve.worker.integration;

import org.junit.jupiter.api.Tag;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.rabbitmq.RabbitMQContainer;
import org.testcontainers.utility.MountableFile;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;

/**
 * Shared Testcontainers PostgreSQL 16 + RabbitMQ 3.13 bootstrap for {@code worker-service}
 * containerized integration tests. Mounts the real {@code init-roles.sh}, {@code rabbitmq.conf},
 * and {@code definitions.json} from {@code infrastructure/} and preserves least-privilege
 * Liquibase and application credentials via {@link DynamicPropertySource}.
 */
@ActiveProfiles("container")
@Tag("container")
public abstract class WorkerContainerBaseIT {

    protected static final String POSTGRES_IMAGE = "postgres:16-alpine";
    protected static final String RABBIT_IMAGE = "rabbitmq:3.13-management-alpine";

    protected static final String DB_NAME = "eve_bi";
    protected static final String SUPERUSER = "eve_user";
    protected static final String LIQUIBASE_USER = "liquibase_ddl";
    protected static final String WORKER_DB_USER = "worker_dml";
    protected static final String BATCH_DB_USER = "batch_dml";
    protected static final String POWERBI_DB_USER = "powerbi_reader";
    protected static final String PASSWORD = "eve_password";

    protected static final String VHOST = "/eve_market";
    protected static final String POLLER_RMQ_USER = "poller_producer";
    protected static final String WORKER_RMQ_USER = "worker_consumer";
    protected static final String MARKET_EXCHANGE = "eve.market.orders";
    protected static final String WORKER_QUEUE = "eve.market.orders.worker";
    protected static final String WORKER_DLQ = "eve.market.orders.dlq";
    protected static final String MARKET_ROUTING_KEY = "eve.market.orders.10000002";

    static final PostgreSQLContainer POSTGRES = createPostgresContainer();
    static final RabbitMQContainer RABBITMQ = createRabbitMqContainer();

    static {
        POSTGRES.start();
        RABBITMQ.start();
    }

    private static PostgreSQLContainer createPostgresContainer() {
        Path initRoles = resolveInfrastructureFile("postgres", "init-roles.sh");
        return new PostgreSQLContainer(POSTGRES_IMAGE)
                .withDatabaseName(DB_NAME)
                .withUsername(SUPERUSER)
                .withPassword(PASSWORD)
                .withEnv("POSTGRES_LIQUIBASE_USER", LIQUIBASE_USER)
                .withEnv("POSTGRES_LIQUIBASE_PASSWORD", PASSWORD)
                .withEnv("POSTGRES_WORKER_USER", WORKER_DB_USER)
                .withEnv("POSTGRES_WORKER_PASSWORD", PASSWORD)
                .withEnv("POSTGRES_BATCH_USER", BATCH_DB_USER)
                .withEnv("POSTGRES_BATCH_PASSWORD", PASSWORD)
                .withEnv("POSTGRES_POWERBI_USER", POWERBI_DB_USER)
                .withEnv("POSTGRES_POWERBI_PASSWORD", PASSWORD)
                .withCopyFileToContainer(MountableFile.forHostPath(initRoles, 0755),
                        "/docker-entrypoint-initdb.d/01-init-roles.sh");
    }

    private static RabbitMQContainer createRabbitMqContainer() {
        Path rabbitConf = resolveInfrastructureFile("rabbitmq", "rabbitmq.conf");
        Path definitions = resolveInfrastructureFile("rabbitmq", "definitions.json");
        return new RabbitMQContainer(RABBIT_IMAGE)
                .withCopyFileToContainer(MountableFile.forHostPath(rabbitConf, 0644), "/etc/rabbitmq/rabbitmq.conf")
                .withCopyFileToContainer(MountableFile.forHostPath(definitions, 0644), "/etc/rabbitmq/definitions.json")
                .waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n", 1)
                        .withStartupTimeout(Duration.ofSeconds(60)));
    }

    @DynamicPropertySource
    static void registerContainerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.rabbitmq.host", RABBITMQ::getHost);
        registry.add("spring.rabbitmq.port", RABBITMQ::getAmqpPort);
    }

    protected static Connection openJdbcConnection(String username, String password) throws SQLException {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), username, password);
    }

    /**
     * Truncates operational staging orders using the PostgreSQL superuser, since {@code worker_dml}
     * is intentionally denied {@code DELETE} and {@code TRUNCATE} in production.
     */
    protected static void truncateStagingOrders() throws SQLException {
        try (Connection conn = openJdbcConnection(SUPERUSER, PASSWORD);
             Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE staging.market_orders");
        }
    }

    protected static void purgeMarketQueues() {
        CachingConnectionFactory adminFactory = createScopedRabbitFactory(SUPERUSER, PASSWORD);
        try {
            RabbitAdmin admin = new RabbitAdmin(adminFactory);
            admin.purgeQueue(WORKER_QUEUE, false);
            admin.purgeQueue(WORKER_DLQ, false);
        } finally {
            adminFactory.destroy();
        }
    }

    protected static CachingConnectionFactory createScopedRabbitFactory(String username, String password) {
        CachingConnectionFactory factory = new CachingConnectionFactory(RABBITMQ.getHost(), RABBITMQ.getAmqpPort());
        factory.setVirtualHost(VHOST);
        factory.setUsername(username);
        factory.setPassword(password);
        return factory;
    }

    protected static Path resolveInfrastructureFile(String... segments) {
        Path relative = Path.of("infrastructure", segments);
        if (Files.exists(relative)) {
            return relative.toAbsolutePath().normalize();
        }
        Path parent = Path.of("..", "infrastructure").resolve(Path.of("", segments));
        if (Files.exists(parent)) {
            return parent.toAbsolutePath().normalize();
        }
        throw new IllegalStateException("Could not locate infrastructure file: " + relative);
    }
}
