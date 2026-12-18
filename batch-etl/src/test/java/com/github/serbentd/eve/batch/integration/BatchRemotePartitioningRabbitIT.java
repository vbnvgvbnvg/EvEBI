package com.github.serbentd.eve.batch.integration;

import com.github.serbentd.eve.batch.BatchEtlApplication;
import com.github.serbentd.eve.batch.domain.FactMarketDailySummaryEntity;
import com.github.serbentd.eve.batch.domain.FactOrderBookLiquidityEntity;
import com.github.serbentd.eve.batch.job.daily.DailyMarketSummaryJobConfig;
import com.github.serbentd.eve.batch.job.liquidity.OrderBookLiquidityJobConfig;
import com.github.serbentd.eve.batch.repository.DimStationRepository;
import com.github.serbentd.eve.batch.repository.FactMarketDailySummaryRepository;
import com.github.serbentd.eve.batch.repository.FactOrderBookLiquidityRepository;
import com.rabbitmq.client.Channel;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ConfigurableApplicationContext;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "eve.batch.remote-partitioning.role=MANAGER",
                "eve.batch.remote-partitioning.amqp-flows-enabled=true",
                "eve.batch.remote-partitioning.heavy-region-slices.10000002=2",
                "spring.rabbitmq.username=batch_manager_producer"
        }
)
class BatchRemotePartitioningRabbitIT extends BatchContainerBaseIT {

    private static final LocalDate TARGET_DATE = LocalDate.of(2026, 11, 3);
    private static final String SNAPSHOT_TIME_STR = "2026-11-03T12:00:00Z";
    private static final String ACCESS_REFUSED_MARKER = "ACCESS_REFUSED";

    private static ConfigurableApplicationContext workerContext;

    private final JobOperator jobOperator;
    private final JobRepository jobRepository;
    private final Job dailyMarketSummaryJob;
    private final Job orderBookLiquidityJob;
    private final FactMarketDailySummaryRepository dailyFactRepository;
    private final FactOrderBookLiquidityRepository liquidityFactRepository;
    private final DimStationRepository dimStationRepository;

    BatchRemotePartitioningRabbitIT(
            JobOperator jobOperator,
            JobRepository jobRepository,
            @Qualifier(DailyMarketSummaryJobConfig.JOB_NAME) Job dailyMarketSummaryJob,
            @Qualifier(OrderBookLiquidityJobConfig.JOB_NAME) Job orderBookLiquidityJob,
            FactMarketDailySummaryRepository dailyFactRepository,
            FactOrderBookLiquidityRepository liquidityFactRepository,
            DimStationRepository dimStationRepository) {
        this.jobOperator = jobOperator;
        this.jobRepository = jobRepository;
        this.dailyMarketSummaryJob = dailyMarketSummaryJob;
        this.orderBookLiquidityJob = orderBookLiquidityJob;
        this.dailyFactRepository = dailyFactRepository;
        this.liquidityFactRepository = liquidityFactRepository;
        this.dimStationRepository = dimStationRepository;
    }

    @BeforeEach
    void setUpWorkerAndResetData() throws SQLException {
        ensureWorkerContextRunning();
        cleanOperationalAndFactTables();
        purgePartitionQueues();
    }

    @AfterAll
    static void stopWorkerContext() {
        if (workerContext != null) {
            workerContext.close();
            workerContext = null;
        }
    }

    private static void ensureWorkerContextRunning() {
        if (workerContext != null && workerContext.isActive()) {
            return;
        }
        workerContext = new SpringApplicationBuilder(BatchEtlApplication.class)
                .profiles("container")
                .run(
                        "--server.port=0",
                        "--management.server.port=0",
                        "--spring.jmx.enabled=false",
                        "--spring.liquibase.enabled=false",
                        "--spring.datasource.url=" + POSTGRES.getJdbcUrl(),
                        "--spring.rabbitmq.host=" + RABBITMQ.getHost(),
                        "--spring.rabbitmq.port=" + RABBITMQ.getAmqpPort(),
                        "--spring.rabbitmq.username=" + BATCH_WORKER_RMQ_USER,
                        "--spring.rabbitmq.password=" + PASSWORD,
                        "--spring.rabbitmq.listener.simple.auto-startup=true",
                        "--eve.batch.remote-partitioning.role=WORKER",
                        "--eve.batch.remote-partitioning.amqp-flows-enabled=true",
                        "--eve.batch.remote-partitioning.worker-concurrency=2",
                        "--eve.batch.schedule.enabled=false"
                );
    }

    @Test
    @DisplayName("Should execute dailyMarketSummaryJob across real Manager and Worker JVMs over RabbitMQ and PostgreSQL")
    void dailyMarketSummaryJob_acrossRealManagerAndWorkerOverRabbitMq_shouldCompleteAllPartitions() throws Exception {
        Instant t0800 = TARGET_DATE.atTime(8, 0).toInstant(ZoneOffset.UTC);
        Instant t1400 = TARGET_DATE.atTime(14, 0).toInstant(ZoneOffset.UTC);

        // The Forge Tritanium (slice 0) + PLEX (slice 1) + Domain Tritanium (standard region partition)
        insertStagingOrder(401L, THE_FORGE_REGION_ID, JITA_SYSTEM_ID, JITA_4_4_STATION_ID,
                TRITANIUM_TYPE_ID, "4.00", 1000L, true, true, "ACTIVE", t0800);
        insertStagingOrder(402L, THE_FORGE_REGION_ID, JITA_SYSTEM_ID, JITA_4_4_STATION_ID,
                TRITANIUM_TYPE_ID, "5.00", 2000L, false, true, "ACTIVE", t1400);
        insertStagingOrder(403L, THE_FORGE_REGION_ID, JITA_SYSTEM_ID, JITA_4_4_STATION_ID,
                PLEX_TYPE_ID, "5000000.00", 10L, false, true, "ACTIVE", t0800);
        insertStagingOrder(404L, DOMAIN_REGION_ID, AMARR_SYSTEM_ID, AMARR_8_STATION_ID,
                TRITANIUM_TYPE_ID, "4.50", 500L, true, true, "ACTIVE", t1400);

        JobParameters params = new JobParametersBuilder()
                .addString("targetDate", TARGET_DATE.toString())
                .addLong("run.id", System.currentTimeMillis())
                .toJobParameters();

        JobExecution execution = awaitJobCompletion(jobRepository, jobOperator.start(dailyMarketSummaryJob, params));
        assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

        List<FactMarketDailySummaryEntity> facts = dailyFactRepository.findAll();
        assertThat(facts).hasSize(3);

        FactMarketDailySummaryEntity forgeTrit = facts.stream()
                .filter(f -> f.getRegionId().equals(THE_FORGE_REGION_ID) && f.getTypeId().equals(TRITANIUM_TYPE_ID))
                .findFirst()
                .orElseThrow();
        assertThat(forgeTrit.getOrderCount()).isEqualTo(2);
        assertThat(forgeTrit.getVolumeTraded()).isEqualTo(3000L);
        assertThat(forgeTrit.getLowPrice()).isEqualByComparingTo("4.00");
        assertThat(forgeTrit.getHighPrice()).isEqualByComparingTo("5.00");

        FactMarketDailySummaryEntity forgePlex = facts.stream()
                .filter(f -> f.getRegionId().equals(THE_FORGE_REGION_ID) && f.getTypeId().equals(PLEX_TYPE_ID))
                .findFirst()
                .orElseThrow();
        assertThat(forgePlex.getVolumeTraded()).isEqualTo(10L);

        FactMarketDailySummaryEntity domainTrit = facts.stream()
                .filter(f -> f.getRegionId().equals(DOMAIN_REGION_ID) && f.getTypeId().equals(TRITANIUM_TYPE_ID))
                .findFirst()
                .orElseThrow();
        assertThat(domainTrit.getVolumeTraded()).isEqualTo(500L);
    }

    @Test
    @DisplayName("Should execute orderBookLiquidityJob across real Manager and Worker over RabbitMQ with concurrent citadel resolution")
    void orderBookLiquidityJob_acrossRealManagerAndWorkerOverRabbitMq_shouldResolveSharedCitadelConcurrently() throws Exception {
        Instant snapshotInstant = Instant.parse(SNAPSHOT_TIME_STR);

        // Two item slices in The Forge sharing the same uncatalogued Upwell Citadel, plus Domain
        insertStagingOrder(501L, THE_FORGE_REGION_ID, JITA_SYSTEM_ID, PERIMETER_CITADEL_ID,
                TRITANIUM_TYPE_ID, "4.10", 1000L, true, true, "ACTIVE", snapshotInstant);
        insertStagingOrder(502L, THE_FORGE_REGION_ID, JITA_SYSTEM_ID, PERIMETER_CITADEL_ID,
                TRITANIUM_TYPE_ID, "4.30", 2000L, false, true, "ACTIVE", snapshotInstant);
        insertStagingOrder(503L, THE_FORGE_REGION_ID, JITA_SYSTEM_ID, PERIMETER_CITADEL_ID,
                PLEX_TYPE_ID, "5100000.00", 25L, false, true, "ACTIVE", snapshotInstant);
        insertStagingOrder(504L, DOMAIN_REGION_ID, AMARR_SYSTEM_ID, AMARR_8_STATION_ID,
                TRITANIUM_TYPE_ID, "4.00", 500L, true, true, "ACTIVE", snapshotInstant);
        insertStagingOrder(505L, DOMAIN_REGION_ID, AMARR_SYSTEM_ID, AMARR_8_STATION_ID,
                TRITANIUM_TYPE_ID, "4.50", 800L, false, true, "ACTIVE", snapshotInstant);

        JobParameters params = new JobParametersBuilder()
                .addString("snapshotTime", SNAPSHOT_TIME_STR)
                .addLong("run.id", System.currentTimeMillis())
                .toJobParameters();

        JobExecution execution = awaitJobCompletion(jobRepository, jobOperator.start(orderBookLiquidityJob, params));
        assertThat(execution.getStatus()).isEqualTo(BatchStatus.COMPLETED);

        assertThat(dimStationRepository.existsById(PERIMETER_CITADEL_ID)).isTrue();
        List<FactOrderBookLiquidityEntity> facts = liquidityFactRepository.findAll();
        assertThat(facts).hasSize(3);

        FactOrderBookLiquidityEntity citadelTrit = facts.stream()
                .filter(f -> f.getLocationId().equals(PERIMETER_CITADEL_ID) && f.getTypeId().equals(TRITANIUM_TYPE_ID))
                .findFirst()
                .orElseThrow();
        assertThat(citadelTrit.getBestBid()).isEqualByComparingTo("4.10");
        assertThat(citadelTrit.getBestAsk()).isEqualByComparingTo("4.30");
        assertThat(citadelTrit.getSpread()).isEqualByComparingTo("0.20");
    }

    @Test
    @DisplayName("Should enforce RabbitMQ least-privilege on batch partition topology and route untrusted messages to DLQ")
    void batchPartitionBrokerSecurityAndDlq_shouldEnforcePoLPAndRoutePoisonMessagesToDlq() throws Exception {
        CachingConnectionFactory managerFactory = createScopedRabbitFactory(BATCH_MANAGER_RMQ_USER, PASSWORD);
        try (Connection connection = managerFactory.createConnection();
             Channel channel = connection.createChannel(false)) {
            assertThatThrownBy(() -> channel.basicGet(PARTITION_QUEUE, true))
                    .hasStackTraceContaining(ACCESS_REFUSED_MARKER);
        } finally {
            managerFactory.destroy();
        }

        CachingConnectionFactory workerFactory = createScopedRabbitFactory(BATCH_WORKER_RMQ_USER, PASSWORD);
        try (Connection connection = workerFactory.createConnection();
             Channel channel = connection.createChannel(false)) {
            assertThatThrownBy(() -> {
                channel.confirmSelect();
                channel.basicPublish(PARTITION_EXCHANGE, PARTITION_ROUTING_KEY, null,
                        "{}".getBytes(StandardCharsets.UTF_8));
                channel.waitForConfirmsOrDie(5_000);
            }).hasStackTraceContaining(ACCESS_REFUSED_MARKER);
        } finally {
            workerFactory.destroy();
        }

        // Publish untrusted poison message as manager; worker must reject without requeue -> lands in partition DLQ
        CachingConnectionFactory producerFactory = createScopedRabbitFactory(BATCH_MANAGER_RMQ_USER, PASSWORD);
        try {
            RabbitTemplate managerTemplate = new RabbitTemplate(producerFactory);
            Message poison = MessageBuilder
                    .withBody("{\"stepName\":\"malicious\"}".getBytes(StandardCharsets.UTF_8))
                    .setContentType(MessageProperties.CONTENT_TYPE_JSON)
                    .setHeader("__TypeId__", "com.evil.ExploitGadget")
                    .build();
            managerTemplate.send(PARTITION_EXCHANGE, PARTITION_ROUTING_KEY, poison);
        } finally {
            producerFactory.destroy();
        }

        CachingConnectionFactory adminFactory = createScopedRabbitFactory(SUPERUSER, PASSWORD);
        try {
            RabbitTemplate adminTemplate = new RabbitTemplate(adminFactory);
            AtomicReference<Message> dlqRef = new AtomicReference<>();

            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                Message dlqMsg = adminTemplate.receive(PARTITION_DLQ, 500);
                if (dlqMsg != null) {
                    dlqRef.set(dlqMsg);
                }
                assertThat(dlqRef.get()).isNotNull();
            });

            assertThat(dlqRef.get().getMessageProperties().getHeaders()).containsKey("x-death");
        } finally {
            adminFactory.destroy();
        }
    }
}
