package com.github.serbentd.eve.batch.integration;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
class BatchPostgresSecurityIT extends BatchContainerBaseIT {

    private static final String INSUFFICIENT_PRIVILEGE_SQL_STATE = "42501";

    private static final List<String> POWERBI_ALLOWED_TABLES = List.of(
            "analytics.dim_date",
            "analytics.dim_time",
            "analytics.dim_region",
            "analytics.dim_item",
            "analytics.dim_station",
            "analytics.fact_market_daily_summary",
            "analytics.fact_order_book_liquidity"
    );

    @Test
    @DisplayName("Should enforce full 3-tier PostgreSQL PoLP across worker_dml, batch_dml, and powerbi_reader")
    void fullThreeTierLeastPrivilegeMatrix_shouldEnforceAllFourDatabaseRoles() throws SQLException {
        // 1. worker_dml: staging only; explicitly denied analytics, batch, and liquibase
        try (Connection workerConn = openJdbcConnection(WORKER_DB_USER, PASSWORD)) {
            assertSelectCountSucceeds(workerConn, "staging.market_orders");
            assertDeniedWithSqlState(workerConn, "DELETE FROM staging.market_orders");
            assertDeniedWithSqlState(workerConn, "SELECT COUNT(*) FROM analytics.dim_region");
            assertDeniedWithSqlState(workerConn, "SELECT COUNT(*) FROM batch.batch_job_instance");
            assertDeniedWithSqlState(workerConn, "SELECT COUNT(*) FROM liquibase.databasechangelog");
        }

        // 2. batch_dml: read-only on staging; DML on analytics & batch; denied DDL & liquibase
        try (Connection batchConn = openJdbcConnection(BATCH_DB_USER, PASSWORD)) {
            assertSelectCountSucceeds(batchConn, "staging.market_orders");
            assertSelectCountSucceeds(batchConn, "analytics.dim_region");
            assertSelectCountSucceeds(batchConn, "batch.batch_job_instance");

            assertDeniedWithSqlState(batchConn,
                    "DELETE FROM staging.market_orders WHERE order_id = -1");
            assertDeniedWithSqlState(batchConn,
                    "UPDATE staging.market_orders SET price = 1.00 WHERE order_id = -1");
            assertDeniedWithSqlState(batchConn,
                    "CREATE TABLE analytics.rogue_table (id INT)");
            assertDeniedWithSqlState(batchConn,
                    "SELECT COUNT(*) FROM liquibase.databasechangelog");
        }

        // 3. powerbi_reader: SELECT strictly on the 7 analytical star-schema tables; denied operational & metadata tables
        try (Connection powerBiConn = openJdbcConnection(POWERBI_DB_USER, PASSWORD)) {
            for (String table : POWERBI_ALLOWED_TABLES) {
                assertSelectCountSucceeds(powerBiConn, table);
            }

            assertDeniedWithSqlState(powerBiConn, "SELECT COUNT(*) FROM analytics.sde_metadata");
            assertDeniedWithSqlState(powerBiConn, "SELECT COUNT(*) FROM staging.market_orders");
            assertDeniedWithSqlState(powerBiConn, "SELECT COUNT(*) FROM batch.batch_job_instance");
            assertDeniedWithSqlState(powerBiConn, "SELECT COUNT(*) FROM liquibase.databasechangelog");
            assertDeniedWithSqlState(powerBiConn, "DELETE FROM analytics.dim_region WHERE region_id = -1");
        }
    }

    private static void assertSelectCountSucceeds(Connection conn, String qualifiedTable) throws SQLException {
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM " + qualifiedTable)) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getLong(1)).isGreaterThanOrEqualTo(0L);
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
