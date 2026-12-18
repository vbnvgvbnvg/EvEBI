package com.github.serbentd.eve.poller.integration;

import com.github.serbentd.eve.common.event.MarketOrderEvent;
import com.github.serbentd.eve.common.event.RegionSnapshotCompletedEvent;
import com.github.serbentd.eve.poller.service.OrderEventPublisher;
import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webtestclient.autoconfigure.AutoConfigureWebTestClient;
import org.springframework.test.web.reactive.server.WebTestClient;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWebTestClient
class PollerRabbitMqIT extends PollerContainerSupport {

    private static final long THE_FORGE_REGION_ID = 10000002L;
    private static final long JITA_SYSTEM_ID = 30000142L;
    private static final long JITA_4_4_STATION_ID = 60003760L;
    private static final long TRITANIUM_TYPE_ID = 34L;
    private static final long SAMPLE_ORDER_ID_1 = 500001L;
    private static final long SAMPLE_ORDER_ID_2 = 500002L;

    private static final String READINESS_PATH = "/actuator/health/readiness";
    private static final String API_KEY_HEADER = "X-API-Key";
    private static final String VALID_API_KEY = "test-api-key";
    private static final String ACCESS_REFUSED_MARKER = "ACCESS_REFUSED";

    private final OrderEventPublisher orderEventPublisher;
    private final WebTestClient webTestClient;
    private final JsonMapper jsonMapper;

    PollerRabbitMqIT(
            OrderEventPublisher orderEventPublisher,
            WebTestClient webTestClient,
            JsonMapper jsonMapper) {
        this.orderEventPublisher = orderEventPublisher;
        this.webTestClient = webTestClient;
        this.jsonMapper = jsonMapper;
    }

    @BeforeEach
    void purgeWorkerQueue() {
        CachingConnectionFactory adminFactory = createScopedConnectionFactory(ADMIN_USER, PASSWORD);
        try {
            RabbitAdmin admin = new RabbitAdmin(adminFactory);
            admin.purgeQueue(WORKER_QUEUE, false);
        } finally {
            adminFactory.destroy();
        }
    }

    @Test
    @DisplayName("Should publish order batch via poller_producer to real RabbitMQ /eve_market worker queue")
    void publishOrderBatch_shouldRouteJsonPayloadToWorkerQueueOnEveMarketVhost() throws Exception {
        OffsetDateTime now = OffsetDateTime.now(ZoneOffset.UTC);
        List<MarketOrderEvent> events = List.of(
                createOrderEvent(SAMPLE_ORDER_ID_1, TRITANIUM_TYPE_ID, new BigDecimal("4.25"), 1000L, "snap-poller-1", now),
                createOrderEvent(SAMPLE_ORDER_ID_2, TRITANIUM_TYPE_ID, new BigDecimal("4.50"), 2500L, "snap-poller-1", now)
        );

        orderEventPublisher.publishOrderBatch(events);

        CachingConnectionFactory adminFactory = createScopedConnectionFactory(ADMIN_USER, PASSWORD);
        try {
            RabbitTemplate adminTemplate = new RabbitTemplate(adminFactory);
            AtomicReference<Message> receivedRef = new AtomicReference<>();

            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                Message msg = adminTemplate.receive(WORKER_QUEUE, 500);
                if (msg != null) {
                    receivedRef.set(msg);
                }
                assertThat(receivedRef.get()).isNotNull();
            });

            Message message = receivedRef.get();
            String json = new String(message.getBody(), StandardCharsets.UTF_8);
            JsonNode root = jsonMapper.readTree(json);

            assertThat(root.isArray()).isTrue();
            assertThat(root).hasSize(2);
            assertThat(root.get(0).get("orderId").asLong()).isEqualTo(SAMPLE_ORDER_ID_1);
            assertThat(root.get(1).get("orderId").asLong()).isEqualTo(SAMPLE_ORDER_ID_2);
            assertThat(root.get(0).get("regionId").asLong()).isEqualTo(THE_FORGE_REGION_ID);
        } finally {
            adminFactory.destroy();
        }
    }

    @Test
    @DisplayName("Should publish RegionSnapshotCompletedEvent to real RabbitMQ /eve_market worker queue")
    void publishSnapshotCompleted_shouldRouteCompletionEventToWorkerQueue() throws Exception {
        OffsetDateTime completedAt = OffsetDateTime.now(ZoneOffset.UTC);
        RegionSnapshotCompletedEvent completion = new RegionSnapshotCompletedEvent(
                THE_FORGE_REGION_ID, "snap-poller-2", 42, 3, completedAt);

        orderEventPublisher.publishSnapshotCompleted(completion);

        CachingConnectionFactory adminFactory = createScopedConnectionFactory(ADMIN_USER, PASSWORD);
        try {
            RabbitTemplate adminTemplate = new RabbitTemplate(adminFactory);
            AtomicReference<Message> receivedRef = new AtomicReference<>();

            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                Message msg = adminTemplate.receive(WORKER_QUEUE, 500);
                if (msg != null) {
                    receivedRef.set(msg);
                }
                assertThat(receivedRef.get()).isNotNull();
            });

            Message message = receivedRef.get();
            String typeId = (String) message.getMessageProperties().getHeaders().get("__TypeId__");
            assertThat(typeId).isEqualTo(RegionSnapshotCompletedEvent.class.getName());

            JsonNode root = jsonMapper.readTree(new String(message.getBody(), StandardCharsets.UTF_8));
            assertThat(root.get("regionId").asLong()).isEqualTo(THE_FORGE_REGION_ID);
            assertThat(root.get("snapshotId").asString()).isEqualTo("snap-poller-2");
            assertThat(root.get("totalOrders").asInt()).isEqualTo(42);
        } finally {
            adminFactory.destroy();
        }
    }

    @Test
    @DisplayName("Should deny queue consumption and declaration for poller_producer on /eve_market vhost")
    void pollerProducer_shouldBeDeniedConsumeAndDeclareByBrokerPoLP() {
        CachingConnectionFactory pollerFactory = createScopedConnectionFactory(POLLER_USER, PASSWORD);
        try (Connection connection = pollerFactory.createConnection()) {
            assertThatThrownBy(() -> {
                try (Channel channel = connection.createChannel(false)) {
                    channel.basicGet(WORKER_QUEUE, true);
                }
            }).hasStackTraceContaining(ACCESS_REFUSED_MARKER);

            assertThatThrownBy(() -> {
                try (Channel channel = connection.createChannel(false)) {
                    channel.queueDeclare("unauthorized.poller.queue", false, false, true, null);
                }
            }).hasStackTraceContaining(ACCESS_REFUSED_MARKER);
        } finally {
            pollerFactory.destroy();
        }
    }

    @Test
    @DisplayName("Should report readiness UP with live RabbitMQ health details when authenticated")
    void readinessProbe_shouldReportRabbitUp() {
        webTestClient.get().uri(READINESS_PATH)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("UP")
                .jsonPath("$.components").doesNotExist();

        webTestClient.get().uri(READINESS_PATH)
                .header(API_KEY_HEADER, VALID_API_KEY)
                .exchange()
                .expectStatus().isOk()
                .expectBody()
                .jsonPath("$.status").isEqualTo("UP")
                .jsonPath("$.components.rabbit.status").isEqualTo("UP");
    }

    private static MarketOrderEvent createOrderEvent(
            long orderId,
            long typeId,
            BigDecimal price,
            long volumeRemain,
            String snapshotId,
            OffsetDateTime timestamp) {
        return new MarketOrderEvent(
                orderId,
                typeId,
                THE_FORGE_REGION_ID,
                JITA_SYSTEM_ID,
                JITA_4_4_STATION_ID,
                price,
                volumeRemain,
                volumeRemain,
                1,
                90,
                false,
                "region",
                snapshotId,
                timestamp,
                timestamp
        );
    }
}
