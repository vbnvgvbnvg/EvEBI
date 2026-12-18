package com.github.serbentd.eve.batch.integration;

import com.github.serbentd.eve.batch.domain.DimItemEntity;
import com.github.serbentd.eve.batch.domain.DimRegionEntity;
import com.github.serbentd.eve.batch.domain.DimStationEntity;
import com.github.serbentd.eve.batch.domain.FactMarketDailySummaryEntity;
import com.github.serbentd.eve.batch.domain.FactOrderBookLiquidityEntity;
import com.github.serbentd.eve.batch.job.daily.DailyMarketSummaryJobConfig;
import com.github.serbentd.eve.batch.job.liquidity.OrderBookLiquidityJobConfig;
import com.github.serbentd.eve.batch.job.sde.ItemDimensionWriter;
import com.github.serbentd.eve.batch.job.sde.SqlDialect;
import com.github.serbentd.eve.batch.job.sde.StationDimensionWriter;
import com.github.serbentd.eve.batch.reaper.AdvisoryLockManager;
import com.github.serbentd.eve.batch.reaper.ResilientJobExecutionReaper;
import com.github.serbentd.eve.batch.repository.DimItemRepository;
import com.github.serbentd.eve.batch.repository.DimRegionRepository;
import com.github.serbentd.eve.batch.repository.DimStationRepository;
import com.github.serbentd.eve.batch.repository.FactMarketDailySummaryRepository;
import com.github.serbentd.eve.batch.repository.FactOrderBookLiquidityRepository;
import com.github.serbentd.eve.batch.repository.StagingMarketOrderRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.infrastructure.item.Chunk;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureMockMvc
class BatchPostgresEtlIT extends BatchContainerBaseIT {

    private static final LocalDate TARGET_DATE = LocalDate.of(2026, 11, 2);
    private static final int EXPECTED_DATE_ID = 20261102;
    private static final String SNAPSHOT_TIME_STR = "2026-11-02T14:30:00Z";
    private static final int EXPECTED_TIME_ID = 1430;

    private static final long QUANTILE_ITEM_ID_1 = 34L;
    private static final long QUANTILE_ITEM_ID_2 = 35L;
    private static final long QUANTILE_ITEM_ID_3 = 36L;
    private static final long QUANTILE_ITEM_ID_4 = 37L;
    private static final long ADVISORY_LOCK_TEST_ID = 777_888_999L;

    private static final String READINESS_PATH = "/actuator/health/readiness";
    private static final String API_KEY_HEADER = "X-API-Key";
    private static final String VALID_API_KEY = "test-api-key";

    private final DataSource dataSource;
    private final JobOperator jobOperator;
    private final JobRepository jobRepository;
    private final Job dailyMarketSummaryJob;
    private final Job orderBookLiquidityJob;
    private final FactMarketDailySummaryRepository dailyFactRepository;
    private final FactOrderBookLiquidityRepository liquidityFactRepository;
    private final StagingMarketOrderRepository stagingRepository;
    private final ItemDimensionWriter itemWriter;
    private final StationDimensionWriter stationWriter;
    private final DimItemRepository itemRepository;
    private final DimStationRepository stationRepository;
    private final DimRegionRepository regionRepository;
    private final AdvisoryLockManager advisoryLockManager;
    private final ResilientJobExecutionReaper reaper;
    private final MockMvc mockMvc;

    BatchPostgresEtlIT(
            DataSource dataSource,
            JobOperator jobOperator,
            JobRepository jobRepository,
            @Qualifier(DailyMarketSummaryJobConfig.JOB_NAME) Job dailyMarketSummaryJob,
            @Qualifier(OrderBookLiquidityJobConfig.JOB_NAME) Job orderBookLiquidityJob,
            FactMarketDailySummaryRepository dailyFactRepository,
            FactOrderBookLiquidityRepository liquidityFactRepository,
            StagingMarketOrderRepository stagingRepository,
            ItemDimensionWriter itemWriter,
            StationDimensionWriter stationWriter,
            DimItemRepository itemRepository,
            DimStationRepository stationRepository,
            DimRegionRepository regionRepository,
            AdvisoryLockManager advisoryLockManager,
            ResilientJobExecutionReaper reaper,
            MockMvc mockMvc) {
        this.dataSource = dataSource;
        this.jobOperator = jobOperator;
        this.jobRepository = jobRepository;
        this.dailyMarketSummaryJob = dailyMarketSummaryJob;
        this.orderBookLiquidityJob = orderBookLiquidityJob;
        this.dailyFactRepository = dailyFactRepository;
        this.liquidityFactRepository = liquidityFactRepository;
        this.stagingRepository = stagingRepository;
        this.itemWriter = itemWriter;
        this.stationWriter = stationWriter;
        this.itemRepository = itemRepository;
        this.stationRepository = stationRepository;
        this.regionRepository = regionRepository;
        this.advisoryLockManager = advisoryLockManager;
        this.reaper = reaper;
        this.mockMvc = mockMvc;
    }

    @BeforeEach
    void resetDatabase() throws SQLException {
        cleanOperationalAndFactTables();
    }

    @Test
    @DisplayName("Should detect POSTGRESQL dialect and report readiness UP with live DB and RabbitMQ")
    void sqlDialectAndReadiness_shouldDetectPostgresAndReportUp() throws Exception {
        assertThat(SqlDialect.detect(dataSource)).isEqualTo(SqlDialect.POSTGRESQL);

        mockMvc.perform(get(READINESS_PATH).header(API_KEY_HEADER, VALID_API_KEY))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.components.db.status").value("UP"))
                .andExpect(jsonPath("$.components.rabbit.status").value("UP"));
    }

    @Test
    @DisplayName("Should execute dailyMarketSummaryJob on PostgreSQL with native OHLC CTE and ON CONFLICT DO UPDATE preserving createdAt")
    void dailyMarketSummaryJob_onPostgres_shouldComputeOhlcAndPreserveCreatedAtOnRerun() throws Exception {
        Instant t0800 = TARGET_DATE.atTime(8, 0).toInstant(ZoneOffset.UTC);
        Instant t1200 = TARGET_DATE.atTime(12, 0).toInstant(ZoneOffset.UTC);
        Instant t1800 = TARGET_DATE.atTime(18, 0).toInstant(ZoneOffset.UTC);

        insertStagingOrder(1001L, THE_FORGE_REGION_ID, JITA_SYSTEM_ID, JITA_4_4_STATION_ID,
                TRITANIUM_TYPE_ID, "4.50", 1000L, false, true, "ACTIVE", t0800);
        insertStagingOrder(1002L, THE_FORGE_REGION_ID, JITA_SYSTEM_ID, JITA_4_4_STATION_ID,
                TRITANIUM_TYPE_ID, "5.00", 2000L, false, true, "ACTIVE", t1200);
        insertStagingOrder(1003L, THE_FORGE_REGION_ID, JITA_SYSTEM_ID, JITA_4_4_STATION_ID,
                TRITANIUM_TYPE_ID, "4.20", 500L, false, true, "ACTIVE", t1800);

        JobParameters run1Params = new JobParametersBuilder()
                .addString("targetDate", TARGET_DATE.toString())
                .addLong("run.id", 1L)
                .toJobParameters();

        JobExecution run1 = awaitJobCompletion(jobRepository, jobOperator.start(dailyMarketSummaryJob, run1Params));
        assertThat(run1.getStatus()).isEqualTo(BatchStatus.COMPLETED);

        FactMarketDailySummaryEntity firstFact = dailyFactRepository
                .findByDateIdAndRegionIdAndTypeId(EXPECTED_DATE_ID, THE_FORGE_REGION_ID, TRITANIUM_TYPE_ID)
                .orElseThrow();
        assertThat(firstFact.getOpenPrice()).isEqualByComparingTo("4.50");
        assertThat(firstFact.getHighPrice()).isEqualByComparingTo("5.00");
        assertThat(firstFact.getLowPrice()).isEqualByComparingTo("4.20");
        assertThat(firstFact.getClosePrice()).isEqualByComparingTo("4.20");
        assertThat(firstFact.getVolumeTraded()).isEqualTo(3500L);
        assertThat(firstFact.getTurnoverIsk()).isEqualByComparingTo("16600.00");
        assertThat(firstFact.getOrderCount()).isEqualTo(3);

        Instant originalCreatedAt = firstFact.getCreatedAt();
        Instant originalUpdatedAt = firstFact.getUpdatedAt();

        // Update staging volume via worker_dml and re-run to exercise PG_UPSERT_SQL DO UPDATE
        insertStagingOrder(1003L, THE_FORGE_REGION_ID, JITA_SYSTEM_ID, JITA_4_4_STATION_ID,
                TRITANIUM_TYPE_ID, "4.20", 1500L, false, true, "ACTIVE", t1800);

        JobParameters run2Params = new JobParametersBuilder()
                .addString("targetDate", TARGET_DATE.toString())
                .addLong("run.id", 2L)
                .toJobParameters();

        JobExecution run2 = awaitJobCompletion(jobRepository, jobOperator.start(dailyMarketSummaryJob, run2Params));
        assertThat(run2.getStatus()).isEqualTo(BatchStatus.COMPLETED);

        List<FactMarketDailySummaryEntity> allFacts = dailyFactRepository.findAll();
        assertThat(allFacts).hasSize(1);
        FactMarketDailySummaryEntity updatedFact = allFacts.getFirst();
        assertThat(updatedFact.getVolumeTraded()).isEqualTo(4500L);
        assertThat(updatedFact.getTurnoverIsk()).isEqualByComparingTo("20800.00");
        assertThat(updatedFact.getCreatedAt()).isEqualTo(originalCreatedAt);
        assertThat(updatedFact.getUpdatedAt()).isAfterOrEqualTo(originalUpdatedAt);
    }

    @Test
    @DisplayName("Should execute orderBookLiquidityJob on PostgreSQL with native upsert and Upwell citadel resolution")
    void orderBookLiquidityJob_onPostgres_shouldAggregateDepthAndResolveUpwellCitadelIdempotently() throws Exception {
        Instant snapshotInstant = Instant.parse(SNAPSHOT_TIME_STR);

        insertStagingOrder(2001L, THE_FORGE_REGION_ID, JITA_SYSTEM_ID, PERIMETER_CITADEL_ID,
                TRITANIUM_TYPE_ID, "4.10", 1000L, true, true, "ACTIVE", snapshotInstant);
        insertStagingOrder(2002L, THE_FORGE_REGION_ID, JITA_SYSTEM_ID, PERIMETER_CITADEL_ID,
                TRITANIUM_TYPE_ID, "4.30", 2000L, false, true, "ACTIVE", snapshotInstant);

        JobParameters run1Params = new JobParametersBuilder()
                .addString("snapshotTime", SNAPSHOT_TIME_STR)
                .addLong("run.id", 1L)
                .toJobParameters();

        JobExecution run1 = awaitJobCompletion(jobRepository, jobOperator.start(orderBookLiquidityJob, run1Params));
        assertThat(run1.getStatus()).isEqualTo(BatchStatus.COMPLETED);

        assertThat(stationRepository.existsById(PERIMETER_CITADEL_ID)).isTrue();
        FactOrderBookLiquidityEntity fact1 = liquidityFactRepository
                .findByDateIdAndTimeIdAndLocationIdAndTypeId(EXPECTED_DATE_ID, EXPECTED_TIME_ID, PERIMETER_CITADEL_ID, TRITANIUM_TYPE_ID)
                .orElseThrow();
        assertThat(fact1.getBestBid()).isEqualByComparingTo("4.10");
        assertThat(fact1.getBestAsk()).isEqualByComparingTo("4.30");
        assertThat(fact1.getSpread()).isEqualByComparingTo("0.20");
        assertThat(fact1.getBuyVolume()).isEqualTo(1000L);
        assertThat(fact1.getSellVolume()).isEqualTo(2000L);

        // Update staging order and re-run to verify PostgreSQL ON CONFLICT idempotency
        insertStagingOrder(2002L, THE_FORGE_REGION_ID, JITA_SYSTEM_ID, PERIMETER_CITADEL_ID,
                TRITANIUM_TYPE_ID, "4.40", 3000L, false, true, "ACTIVE", snapshotInstant);

        JobParameters run2Params = new JobParametersBuilder()
                .addString("snapshotTime", SNAPSHOT_TIME_STR)
                .addLong("run.id", 2L)
                .toJobParameters();

        JobExecution run2 = awaitJobCompletion(jobRepository, jobOperator.start(orderBookLiquidityJob, run2Params));
        assertThat(run2.getStatus()).isEqualTo(BatchStatus.COMPLETED);

        List<FactOrderBookLiquidityEntity> allFacts = liquidityFactRepository.findAll();
        assertThat(allFacts).hasSize(1);
        assertThat(allFacts.getFirst().getBestAsk()).isEqualByComparingTo("4.40");
        assertThat(allFacts.getFirst().getSpread()).isEqualByComparingTo("0.30");
        assertThat(allFacts.getFirst().getSellVolume()).isEqualTo(3000L);
    }

    @Test
    @DisplayName("Should execute ItemDimensionWriter and StationDimensionWriter native PostgreSQL upserts and region guards")
    void sdeDimensionWriters_onPostgres_shouldExecuteNativeUpsertsAndGuardRegions() {
        Instant initialTime = Instant.now().minus(1, ChronoUnit.DAYS).truncatedTo(ChronoUnit.SECONDS);
        Instant updateTime = Instant.now().truncatedTo(ChronoUnit.SECONDS);

        itemWriter.write(new Chunk<>(List.of(
                DimItemEntity.builder()
                        .typeId(TEST_BATTLESHIP_TYPE_ID)
                        .typeName("Test Battleship")
                        .groupId(27L)
                        .groupName("Battleship")
                        .categoryId(6L)
                        .categoryName("Ship")
                        .marketGroupId(400L)
                        .volume(new BigDecimal("480000.0000"))
                        .packagedVolume(new BigDecimal("50000.0000"))
                        .portionSize(1)
                        .isPublished(true)
                        .createdAt(initialTime)
                        .updatedAt(initialTime)
                        .build())));

        itemWriter.write(new Chunk<>(List.of(
                DimItemEntity.builder()
                        .typeId(TEST_BATTLESHIP_TYPE_ID)
                        .typeName("Test Battleship Mark II")
                        .groupId(27L)
                        .groupName("Battleship")
                        .categoryId(6L)
                        .categoryName("Ship")
                        .marketGroupId(400L)
                        .volume(new BigDecimal("490000.0000"))
                        .packagedVolume(new BigDecimal("50000.0000"))
                        .portionSize(1)
                        .isPublished(true)
                        .createdAt(updateTime)
                        .updatedAt(updateTime)
                        .build())));

        DimItemEntity reloadedItem = itemRepository.findById(TEST_BATTLESHIP_TYPE_ID).orElseThrow();
        assertThat(reloadedItem.getTypeName()).isEqualTo("Test Battleship Mark II");
        assertThat(reloadedItem.getVolume()).isEqualByComparingTo("490000.0000");
        assertThat(reloadedItem.getCreatedAt()).isEqualTo(initialTime);
        assertThat(reloadedItem.getUpdatedAt()).isEqualTo(updateTime);

        String curatedForgeName = regionRepository.findById(THE_FORGE_REGION_ID)
                .map(DimRegionEntity::getRegionName)
                .orElseThrow();

        stationWriter.write(new Chunk<>(List.of(
                buildStation(TEST_OUTPOST_STATION_ID, "Outpost Alpha", THE_FORGE_REGION_ID, initialTime),
                buildStation(TEST_CITADEL_REGION_STATION_ID, "Citadel Region Station", THE_CITADEL_REGION_ID, initialTime))));

        stationWriter.write(new Chunk<>(List.of(
                buildStation(TEST_OUTPOST_STATION_ID, "Outpost Alpha Upgraded", THE_FORGE_REGION_ID, updateTime))));

        DimStationEntity reloadedStation = stationRepository.findById(TEST_OUTPOST_STATION_ID).orElseThrow();
        assertThat(reloadedStation.getStationName()).isEqualTo("Outpost Alpha Upgraded");
        assertThat(reloadedStation.getCreatedAt()).isEqualTo(initialTime);
        assertThat(reloadedStation.getUpdatedAt()).isEqualTo(updateTime);

        assertThat(regionRepository.findById(THE_CITADEL_REGION_ID))
                .map(DimRegionEntity::getRegionName)
                .contains("Unknown Region (" + THE_CITADEL_REGION_ID + ")");
        assertThat(regionRepository.findById(THE_FORGE_REGION_ID))
                .map(DimRegionEntity::getRegionName)
                .contains(curatedForgeName);
    }

    @Test
    @DisplayName("Should compute balanced typeId quantile boundaries via native PostgreSQL NTILE window query")
    void quantilePartitionQuery_onPostgres_shouldComputeBalancedTypeIdBoundaries() throws SQLException {
        Instant now = Instant.now().truncatedTo(ChronoUnit.SECONDS);
        insertStagingOrder(3001L, THE_FORGE_REGION_ID, JITA_SYSTEM_ID, JITA_4_4_STATION_ID,
                QUANTILE_ITEM_ID_1, "5.00", 10L, false, true, "ACTIVE", now);
        insertStagingOrder(3002L, THE_FORGE_REGION_ID, JITA_SYSTEM_ID, JITA_4_4_STATION_ID,
                QUANTILE_ITEM_ID_2, "6.00", 10L, false, true, "ACTIVE", now);
        insertStagingOrder(3003L, THE_FORGE_REGION_ID, JITA_SYSTEM_ID, JITA_4_4_STATION_ID,
                QUANTILE_ITEM_ID_3, "7.00", 10L, false, true, "ACTIVE", now);
        insertStagingOrder(3004L, THE_FORGE_REGION_ID, JITA_SYSTEM_ID, JITA_4_4_STATION_ID,
                QUANTILE_ITEM_ID_4, "8.00", 10L, false, true, "ACTIVE", now);

        List<Long> boundaries = stagingRepository.findTypeIdQuantileBoundaries(THE_FORGE_REGION_ID, 2);

        assertThat(boundaries).containsExactly(QUANTILE_ITEM_ID_1, QUANTILE_ITEM_ID_3);
    }

    @Test
    @DisplayName("Should enforce real PostgreSQL session advisory locks and reap severed job executions")
    void advisoryLocksAndReaper_onPostgres_shouldEnforceRealSessionLocksAndReapSeveredJobs() throws Exception {
        // 1. Verify AdvisoryLockManager acquires a physical PostgreSQL session advisory lock
        assertThat(advisoryLockManager.tryLock(ADVISORY_LOCK_TEST_ID)).isTrue();
        try {
            try (Connection observerConn = openJdbcConnection(BATCH_DB_USER, PASSWORD)) {
                assertThat(countGrantedAdvisoryLocks(observerConn)).isGreaterThanOrEqualTo(1);
                assertThat(tryExternalAdvisoryLock(observerConn, ADVISORY_LOCK_TEST_ID)).isFalse();
            }
        } finally {
            assertThat(advisoryLockManager.unlock(ADVISORY_LOCK_TEST_ID)).isTrue();
        }

        try (Connection observerConn = openJdbcConnection(BATCH_DB_USER, PASSWORD)) {
            assertThat(tryExternalAdvisoryLock(observerConn, ADVISORY_LOCK_TEST_ID)).isTrue();
            unlockExternalAdvisoryLock(observerConn, ADVISORY_LOCK_TEST_ID);
        }

        // 2. Verify ResilientJobExecutionReaper leaves live-locked execution untouched and reaps after socket sever
        JobParameters params = new JobParametersBuilder()
                .addLong("reaperTestRunId", System.currentTimeMillis())
                .toJobParameters();
        JobExecution execution = jobRepository.createJobExecution(DailyMarketSummaryJobConfig.JOB_NAME, params);
        execution.setStatus(BatchStatus.STARTED);
        jobRepository.update(execution);

        try (Connection livePodConn = openJdbcConnection(BATCH_DB_USER, PASSWORD)) {
            assertThat(tryExternalAdvisoryLock(livePodConn, execution.getId())).isTrue();

            reaper.reapOrphanedExecutions();
            JobExecution whileAlive = jobRepository.getJobExecution(execution.getId());
            assertThat(whileAlive).isNotNull();
            assertThat(whileAlive.getStatus()).isEqualTo(BatchStatus.STARTED);
        }
        // Closing livePodConn severs the PostgreSQL session and releases its session advisory lock

        int reaped = reaper.reapOrphanedExecutions();
        assertThat(reaped).isGreaterThanOrEqualTo(1);

        JobExecution afterCrash = jobRepository.getJobExecution(execution.getId());
        assertThat(afterCrash).isNotNull();
        assertThat(afterCrash.getStatus()).isEqualTo(BatchStatus.FAILED);
        assertThat(afterCrash.getExitStatus().getExitCode()).isEqualTo("ABANDONED");
        assertThat(afterCrash.getEndTime()).isNotNull();
    }

    private static int countGrantedAdvisoryLocks(Connection conn) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT COUNT(*) FROM pg_locks WHERE locktype = 'advisory' AND granted = TRUE");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static boolean tryExternalAdvisoryLock(Connection conn, long lockId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_try_advisory_lock(?)")) {
            ps.setLong(1, lockId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        }
    }

    private static void unlockExternalAdvisoryLock(Connection conn, long lockId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_advisory_unlock(?)")) {
            ps.setLong(1, lockId);
            ps.executeQuery();
        }
    }

    private static DimStationEntity buildStation(long stationId, String stationName, long regionId, Instant timestamp) {
        return DimStationEntity.builder()
                .stationId(stationId)
                .stationName(stationName)
                .solarSystemId(JITA_SYSTEM_ID)
                .solarSystemName("Jita")
                .regionId(regionId)
                .securityStatus(new BigDecimal("0.95"))
                .securityClass("HIGH_SEC")
                .isStructure(false)
                .createdAt(timestamp)
                .updatedAt(timestamp)
                .build();
    }
}
