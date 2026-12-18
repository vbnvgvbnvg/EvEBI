package com.github.serbentd.eve.batch.integration;

import org.junit.jupiter.api.Tag;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.repository.JobRepository;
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
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Shared Testcontainers PostgreSQL 16 + RabbitMQ 3.13 bootstrap for {@code batch-etl}
 * containerized integration tests. Mounts the real {@code init-roles.sh}, {@code rabbitmq.conf},
 * and {@code definitions.json} from {@code infrastructure/} and preserves least-privilege
 * Liquibase and application credentials via {@link DynamicPropertySource}.
 */
@ActiveProfiles("container")
@Tag("container")
public abstract class BatchContainerBaseIT {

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
    protected static final String BATCH_MANAGER_RMQ_USER = "batch_manager_producer";
    protected static final String BATCH_WORKER_RMQ_USER = "batch_worker_consumer";
    protected static final String PARTITION_EXCHANGE = "eve.batch.partition.exchange";
    protected static final String PARTITION_QUEUE = "eve.batch.partition.requests";
    protected static final String PARTITION_ROUTING_KEY = "eve.batch.partition.requests";
    protected static final String PARTITION_DLQ = "eve.batch.partition.dlq";

    protected static final long THE_FORGE_REGION_ID = 10000002L;
    protected static final long DOMAIN_REGION_ID = 10000043L;
    protected static final long THE_CITADEL_REGION_ID = 10000033L;
    protected static final long JITA_SYSTEM_ID = 30000142L;
    protected static final long AMARR_SYSTEM_ID = 30002187L;
    protected static final long JITA_4_4_STATION_ID = 60003760L;
    protected static final long AMARR_8_STATION_ID = 60008494L;
    protected static final long PERIMETER_CITADEL_ID = 1040000000099L;
    protected static final long TEST_OUTPOST_STATION_ID = 69990001L;
    protected static final long TEST_CITADEL_REGION_STATION_ID = 69990002L;
    protected static final long TRITANIUM_TYPE_ID = 34L;
    protected static final long PLEX_TYPE_ID = 29668L;
    protected static final long TEST_BATTLESHIP_TYPE_ID = 999901L;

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
     * Inserts a staging market order using {@code worker_dml} credentials (matching production,
     * since {@code batch_dml} only holds read-only {@code SELECT} rights on {@code staging}).
     */
    protected static void insertStagingOrder(
            long orderId,
            long regionId,
            long systemId,
            long locationId,
            long typeId,
            String price,
            long volumeRemain,
            boolean isBuyOrder,
            boolean isActive,
            String status,
            Instant issued) throws SQLException {

        Timestamp issuedTs = Timestamp.from(issued);
        try (Connection conn = openJdbcConnection(WORKER_DB_USER, PASSWORD);
             PreparedStatement ps = conn.prepareStatement("""
                     INSERT INTO staging.market_orders (
                         order_id, type_id, region_id, system_id, location_id,
                         price, volume_remain, volume_total, min_volume, duration,
                         is_buy_order, order_range, status, is_active, snapshot_id,
                         issued, polled_at, created_at, updated_at
                     ) VALUES (?, ?, ?, ?, ?, CAST(? AS NUMERIC(18,2)), ?, ?, 1, 90, ?, 'region', ?, ?, 'it-snap', ?, ?, ?, ?)
                     ON CONFLICT (order_id) DO UPDATE SET
                         price = EXCLUDED.price,
                         volume_remain = EXCLUDED.volume_remain,
                         status = EXCLUDED.status,
                         is_active = EXCLUDED.is_active,
                         updated_at = EXCLUDED.updated_at
                     """)) {
            ps.setLong(1, orderId);
            ps.setLong(2, typeId);
            ps.setLong(3, regionId);
            ps.setLong(4, systemId);
            ps.setLong(5, locationId);
            ps.setString(6, price);
            ps.setLong(7, volumeRemain);
            ps.setLong(8, volumeRemain);
            ps.setBoolean(9, isBuyOrder);
            ps.setString(10, status);
            ps.setBoolean(11, isActive);
            ps.setTimestamp(12, issuedTs);
            ps.setTimestamp(13, issuedTs);
            ps.setTimestamp(14, issuedTs);
            ps.setTimestamp(15, issuedTs);
            ps.executeUpdate();
        }
    }

    /**
     * Truncates staging orders and fact tables and removes synthetic test dimensions using
     * superuser credentials while preserving Liquibase's baseline CSV seed rows.
     */
    protected static void cleanOperationalAndFactTables() throws SQLException {
        try (Connection conn = openJdbcConnection(SUPERUSER, PASSWORD);
             Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE analytics.fact_market_daily_summary, analytics.fact_order_book_liquidity, staging.market_orders");
            stmt.execute("DELETE FROM analytics.dim_station WHERE station_id IN ("
                    + PERIMETER_CITADEL_ID + ", "
                    + TEST_OUTPOST_STATION_ID + ", "
                    + TEST_CITADEL_REGION_STATION_ID + ")");
            stmt.execute("DELETE FROM analytics.dim_item WHERE type_id IN (" + TEST_BATTLESHIP_TYPE_ID + ")");
            stmt.execute("DELETE FROM analytics.dim_region WHERE region_id IN (" + THE_CITADEL_REGION_ID + ")");
        }
    }

    protected static void purgePartitionQueues() {
        CachingConnectionFactory adminFactory = createScopedRabbitFactory(SUPERUSER, PASSWORD);
        try {
            RabbitAdmin admin = new RabbitAdmin(adminFactory);
            admin.purgeQueue(PARTITION_QUEUE, false);
            admin.purgeQueue(PARTITION_DLQ, false);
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

    protected static JobExecution awaitJobCompletion(JobRepository jobRepository, JobExecution initial) {
        AtomicReference<JobExecution> latest = new AtomicReference<>(initial);
        await().atMost(Duration.ofSeconds(45)).untilAsserted(() -> {
            JobExecution reloaded = jobRepository.getJobExecution(initial.getId());
            assertThat(reloaded).isNotNull();
            latest.set(reloaded);
            assertThat(reloaded.isRunning()).isFalse();
            assertThat(reloaded.getEndTime()).isNotNull();
        });
        return latest.get();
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
