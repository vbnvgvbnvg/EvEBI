package com.github.serbentd.eve.poller.integration;

import org.junit.jupiter.api.Tag;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.rabbitmq.RabbitMQContainer;
import org.testcontainers.utility.MountableFile;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

/**
 * Shared Testcontainers RabbitMQ bootstrap for {@code ingestion-poller} containerized tests.
 * Starts a single {@code rabbitmq:3.13-management-alpine} container per module JVM, mounting the
 * repository's production {@code rabbitmq.conf} and {@code definitions.json}.
 */
@ActiveProfiles("container")
@Tag("container")
public abstract class PollerContainerSupport {

    protected static final String RABBIT_IMAGE = "rabbitmq:3.13-management-alpine";
    protected static final String VHOST = "/eve_market";
    protected static final String ADMIN_USER = "eve_user";
    protected static final String POLLER_USER = "poller_producer";
    protected static final String PASSWORD = "eve_password";
    protected static final String MARKET_EXCHANGE = "eve.market.orders";
    protected static final String WORKER_QUEUE = "eve.market.orders.worker";

    static final RabbitMQContainer RABBITMQ = createRabbitMqContainer();

    static {
        RABBITMQ.start();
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
        registry.add("spring.rabbitmq.host", RABBITMQ::getHost);
        registry.add("spring.rabbitmq.port", RABBITMQ::getAmqpPort);
    }

    protected static CachingConnectionFactory createScopedConnectionFactory(String username, String password) {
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
