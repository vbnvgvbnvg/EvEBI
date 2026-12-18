package com.github.serbentd.eve.worker.integration;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
class WorkerPostgresSecurityIT extends WorkerContainerBaseIT {

    private static final String INSUFFICIENT_PRIVILEGE_SQL_STATE = "42501";
    private static final long SECURITY_TEST_ORDER_ID = 987654321L;
    private static final long TRITANIUM_TYPE_ID = 34L;
    private static final long THE_FORGE_REGION_ID = 10000002L;
    private static final long JITA_SYSTEM_ID = 30000142L;
    private static final long JITA_4_4_STATION_ID = 60003760L;

    @Test
    @DisplayName("Should isolate Liquibase metadata tables in dedicated liquibase schema instead of public")
    void liquibaseSchemaIsolation_shouldTrackChangelogInLiquibaseSchemaOnly() throws SQLException {
        try (Connection conn = openJdbcConnection(LIQUIBASE_USER, PASSWORD);
             PreparedStatement ps = conn.prepareStatement("""
                     SELECT table_schema
                     FROM information_schema.tables
                     WHERE table_name = 'databasechangelog'
                     """);
             ResultSet rs = ps.executeQuery()) {

            boolean foundLiquibaseSchema = false;
            boolean foundPublicSchema = false;
            while (rs.next()) {
                String schema = rs.getString("table_schema");
                if ("liquibase".equalsIgnoreCase(schema)) {
                    foundLiquibaseSchema = true;
                }
                if ("public".equalsIgnoreCase(schema)) {
                    foundPublicSchema = true;
                }
            }

            assertThat(foundLiquibaseSchema).isTrue();
            assertThat(foundPublicSchema).isFalse();
        }
    }

    @Test
    @DisplayName("Should enforce PostgreSQL least-privilege boundaries for worker_dml, batch_dml, and powerbi_reader")
    void postgresLeastPrivilegeMatrix_shouldEnforceWorkerBatchAndPowerBiBoundaries() throws SQLException {
        try {
            try (Connection workerConn = openJdbcConnection(WORKER_DB_USER, PASSWORD)) {
                try (PreparedStatement insert = workerConn.prepareStatement("""
                        INSERT INTO staging.market_orders (
                            order_id, type_id, region_id, system_id, location_id,
                            price, volume_remain, volume_total, min_volume, duration,
                            is_buy_order, order_range, status, is_active, snapshot_id,
                            issued, polled_at, created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, 10.00, 100, 100, 1, 90, false, 'region', 'ACTIVE', true, 'sec-test',
                                  NOW(), NOW(), NOW(), NOW())
                        """)) {
                    insert.setLong(1, SECURITY_TEST_ORDER_ID);
                    insert.setLong(2, TRITANIUM_TYPE_ID);
                    insert.setLong(3, THE_FORGE_REGION_ID);
                    insert.setLong(4, JITA_SYSTEM_ID);
                    insert.setLong(5, JITA_4_4_STATION_ID);
                    assertThat(insert.executeUpdate()).isEqualTo(1);
                }

                try (PreparedStatement update = workerConn.prepareStatement(
                        "UPDATE staging.market_orders SET price = 12.50 WHERE order_id = ?")) {
                    update.setLong(1, SECURITY_TEST_ORDER_ID);
                    assertThat(update.executeUpdate()).isEqualTo(1);
                }

                assertDeniedWithSqlState(workerConn, "DELETE FROM staging.market_orders WHERE order_id = " + SECURITY_TEST_ORDER_ID);
                assertDeniedWithSqlState(workerConn, "TRUNCATE TABLE staging.market_orders");
                assertDeniedWithSqlState(workerConn, "CREATE TABLE staging.rogue_table (id INT)");
                assertDeniedWithSqlState(workerConn, "CREATE TABLE public.rogue_table (id INT)");
                assertDeniedWithSqlState(workerConn, "SELECT COUNT(*) FROM liquibase.databasechangelog");
            }

            try (Connection batchConn = openJdbcConnection(BATCH_DB_USER, PASSWORD);
                 Statement stmt = batchConn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM staging.market_orders")) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getLong(1)).isGreaterThanOrEqualTo(1L);

                assertDeniedWithSqlState(batchConn,
                        "UPDATE staging.market_orders SET price = 1.00 WHERE order_id = " + SECURITY_TEST_ORDER_ID);
                assertDeniedWithSqlState(batchConn,
                        "DELETE FROM staging.market_orders WHERE order_id = " + SECURITY_TEST_ORDER_ID);
            }

            try (Connection powerBiConn = openJdbcConnection(POWERBI_DB_USER, PASSWORD)) {
                assertDeniedWithSqlState(powerBiConn, "SELECT COUNT(*) FROM staging.market_orders");
            }
        } finally {
            truncateStagingOrders();
        }
    }

    private static void assertDeniedWithSqlState(Connection conn, String sql) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            assertThatThrownBy(() -> stmt.execute(sql))
                    .isInstanceOf(SQLException.class)
                    .satisfies(ex -> assertThat(((SQLException) ex).getSQLState())
                            .isEqualTo(INSUFFICIENT_PRIVILEGE_SQL_STATE));
        }
    }
}
