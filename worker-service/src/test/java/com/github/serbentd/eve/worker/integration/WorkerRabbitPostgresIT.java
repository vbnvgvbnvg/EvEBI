package com.github.serbentd.eve.worker.integration;

import com.github.serbentd.eve.common.event.MarketOrderEvent;
import com.github.serbentd.eve.common.event.RegionSnapshotCompletedEvent;
import com.github.serbentd.eve.worker.domain.MarketOrderEntity;
import com.github.serbentd.eve.worker.domain.OrderStatus;
import com.github.serbentd.eve.worker.repository.MarketOrderRepository;
import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureMockMvc
class WorkerRabbitPostgresIT extends WorkerContainerBaseIT {

    private static final long THE_FORGE_REGION_ID = 10000002L;
    private static final long JITA_SYSTEM_ID = 30000142L;
    private static final long JITA_4_4_STATION_ID = 60003760L;
    private static final long TRITANIUM_TYPE_ID = 34L;

    private static final long ORDER_ID_1 = 1001L;
    private static final long ORDER_ID_2 = 1002L;
    private static final long ORDER_ID_3 = 1003L;

    private static final String LIVENESS_PATH = "/actuator/health/liveness";
    private static final String READINESS_PATH = "/actuator/health/readiness";
    private static final String API_KEY_HEADER = "X-API-Key";
    private static final String VALID_API_KEY = "test-api-key";
    private static final String ACCESS_REFUSED_MARKER = "ACCESS_REFUSED";

    private final MarketOrderRepository repository;
    private final MessageConverter jsonMessageConverter;
    private final MockMvc mockMvc;

    WorkerRabbitPostgresIT(
            MarketOrderRepository repository,
            MessageConverter jsonMessageConverter,
            MockMvc mockMvc) {
        this.repository = repository;
        this.jsonMessageConverter = jsonMessageConverter;
        this.mockMvc = mockMvc;
    }

    @BeforeEach
    void resetState() throws SQLException {
        truncateStagingOrders();
        purgeMarketQueues();
    }

    @Test
    @DisplayName("Should consume order batch published by poller_producer and persist via worker_dml into PostgreSQL")
    void orderBatchPublishedByPollerProducer_shouldBeConsumedAndPersistedToPostgres() {
        OffsetDateTime now = OffsetDateTime.now(ZoneOffset.UTC);
        List<MarketOrderEvent> events = List.of(
                createOrderEvent(ORDER_ID_1, new BigDecimal("10.50"), 50L, "snap-it-1", now),
                createOrderEvent(ORDER_ID_2, new BigDecimal("11.00"), 100L, "snap-it-1", now)
        );

        publishAsPoller(events);

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(repository.count()).isEqualTo(2L));

        MarketOrderEntity order1 = repository.findById(ORDER_ID_1).orElseThrow();
        assertThat(order1.getPrice()).isEqualByComparingTo("10.50");
        assertThat(order1.getVolumeRemain()).isEqualTo(50L);
        assertThat(order1.getStatus()).isEqualTo(OrderStatus.ACTIVE);
        assertThat(order1.getIsActive()).isTrue();
        assertThat(order1.getSnapshotId()).isEqualTo("snap-it-1");
        assertThat(order1.getCreatedAt()).isNotNull();

        MarketOrderEntity order2 = repository.findById(ORDER_ID_2).orElseThrow();
        assertThat(order2.getPrice()).isEqualByComparingTo("11.00");
        assertThat(order2.getStatus()).isEqualTo(OrderStatus.ACTIVE);
    }

    @Test
    @DisplayName("Should update existing orders preserving createdAt and mark stale orders FINISHED on reconciliation")
    void orderUpdateAndSnapshotReconciliation_shouldUpdateInPlaceAndFinishStaleOrders() {
        OffsetDateTime t1 = OffsetDateTime.now(ZoneOffset.UTC).minusMinutes(10);
        OffsetDateTime t2 = OffsetDateTime.now(ZoneOffset.UTC);

        publishAsPoller(List.of(
                createOrderEvent(ORDER_ID_1, new BigDecimal("100.00"), 10L, "snap-1", t1),
                createOrderEvent(ORDER_ID_2, new BigDecimal("105.00"), 20L, "snap-1", t1),
                createOrderEvent(ORDER_ID_3, new BigDecimal("110.00"), 30L, "snap-1", t1)
        ));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(repository.count()).isEqualTo(3L));

        OffsetDateTime originalCreatedAt = repository.findById(ORDER_ID_1).orElseThrow().getCreatedAt();

        // Snapshot 2 updates ORDER_ID_1 & ORDER_ID_2 and omits ORDER_ID_3
        publishAsPoller(List.of(
                createOrderEvent(ORDER_ID_1, new BigDecimal("99.00"), 8L, "snap-2", t2),
                createOrderEvent(ORDER_ID_2, new BigDecimal("105.00"), 20L, "snap-2", t2)
        ));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(repository.findById(ORDER_ID_1))
                        .map(MarketOrderEntity::getSnapshotId)
                        .contains("snap-2"));

        publishAsPoller(new RegionSnapshotCompletedEvent(THE_FORGE_REGION_ID, "snap-2", 2, 1, t2));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            MarketOrderEntity stale = repository.findById(ORDER_ID_3).orElseThrow();
            assertThat(stale.getStatus()).isEqualTo(OrderStatus.FINISHED);
            assertThat(stale.getIsActive()).isFalse();
            assertThat(stale.getFinishedAt()).isNotNull();
        });

        MarketOrderEntity updated = repository.findById(ORDER_ID_1).orElseThrow();
        assertThat(updated.getPrice()).isEqualByComparingTo("99.00");
        assertThat(updated.getVolumeRemain()).isEqualTo(8L);
        assertThat(updated.getStatus()).isEqualTo(OrderStatus.ACTIVE);
        assertThat(updated.getIsActive()).isTrue();
        assertThat(updated.getCreatedAt()).isEqualTo(originalCreatedAt);
    }

    @Test
    @DisplayName("Should route malformed JSON and untrusted __TypeId__ poison messages to dead-letter queue")
    void malformedAndUntrustedMessages_shouldRouteToDeadLetterQueue() {
        CachingConnectionFactory pollerFactory = createScopedRabbitFactory(POLLER_RMQ_USER, PASSWORD);
        try {
            RabbitTemplate pollerTemplate = new RabbitTemplate(pollerFactory);

            Message malformedJson = MessageBuilder
                    .withBody("{corrupt-json".getBytes(StandardCharsets.UTF_8))
                    .setContentType(MessageProperties.CONTENT_TYPE_JSON)
                    .build();

            Message untrustedType = MessageBuilder
                    .withBody("[{\"orderId\":9999}]".getBytes(StandardCharsets.UTF_8))
                    .setContentType(MessageProperties.CONTENT_TYPE_JSON)
                    .setHeader("__TypeId__", "com.evil.ExploitGadget")
                    .build();

            pollerTemplate.send(MARKET_EXCHANGE, MARKET_ROUTING_KEY, malformedJson);
            pollerTemplate.send(MARKET_EXCHANGE, MARKET_ROUTING_KEY, untrustedType);
        } finally {
            pollerFactory.destroy();
        }

        CachingConnectionFactory adminFactory = createScopedRabbitFactory(SUPERUSER, PASSWORD);
        try {
            RabbitTemplate adminTemplate = new RabbitTemplate(adminFactory);
            List<Message> deadLetterMessages = new ArrayList<>();

            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                Message dlqMsg = adminTemplate.receive(WORKER_DLQ, 500);
                if (dlqMsg != null) {
                    deadLetterMessages.add(dlqMsg);
                }
                assertThat(deadLetterMessages).hasSize(2);
            });

            assertThat(deadLetterMessages)
                    .allSatisfy(msg -> assertThat(msg.getMessageProperties().getHeaders()).containsKey("x-death"));
            assertThat(repository.count()).isZero();
        } finally {
            adminFactory.destroy();
        }
    }

    @Test
    @DisplayName("Should deny exchange publish for worker_consumer on /eve_market vhost")
    void workerConsumer_shouldBeDeniedPublishByBrokerPoLP() {
        CachingConnectionFactory workerFactory = createScopedRabbitFactory(WORKER_RMQ_USER, PASSWORD);
        try (Connection connection = workerFactory.createConnection();
             Channel channel = connection.createChannel(false)) {

            assertThatThrownBy(() -> {
                channel.confirmSelect();
                channel.basicPublish(MARKET_EXCHANGE, MARKET_ROUTING_KEY, null, "[]".getBytes(StandardCharsets.UTF_8));
                channel.waitForConfirmsOrDie(5_000);
            }).hasStackTraceContaining(ACCESS_REFUSED_MARKER);
        } catch (Exception e) {
            throw new AssertionError("Unexpected channel setup failure", e);
        } finally {
            workerFactory.destroy();
        }
    }

    @Test
    @DisplayName("Should report liveness and readiness UP with live PostgreSQL and RabbitMQ contributors")
    void healthProbes_shouldReportLiveAndReadyWithRealPostgresAndRabbit() throws Exception {
        mockMvc.perform(get(LIVENESS_PATH))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));

        mockMvc.perform(get(READINESS_PATH).header(API_KEY_HEADER, VALID_API_KEY))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.components.db.status").value("UP"))
                .andExpect(jsonPath("$.components.rabbit.status").value("UP"));
    }

    private void publishAsPoller(Object payload) {
        CachingConnectionFactory pollerFactory = createScopedRabbitFactory(POLLER_RMQ_USER, PASSWORD);
        try {
            RabbitTemplate template = new RabbitTemplate(pollerFactory);
            template.setMessageConverter(jsonMessageConverter);
            template.convertAndSend(MARKET_EXCHANGE, MARKET_ROUTING_KEY, payload);
        } finally {
            pollerFactory.destroy();
        }
    }

    private static MarketOrderEvent createOrderEvent(
            long orderId,
            BigDecimal price,
            long volumeRemain,
            String snapshotId,
            OffsetDateTime timestamp) {
        return new MarketOrderEvent(
                orderId,
                TRITANIUM_TYPE_ID,
                THE_FORGE_REGION_ID,
                JITA_SYSTEM_ID,
                JITA_4_4_STATION_ID,
                price,
                volumeRemain,
                100L,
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
