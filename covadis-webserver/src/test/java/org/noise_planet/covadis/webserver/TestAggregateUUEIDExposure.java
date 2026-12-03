package org.noise_planet.covadis.webserver;

import org.h2gis.api.EmptyProgressVisitor;
import org.junit.jupiter.api.*;
import org.noise_planet.covadis.scripts.CBS.AggregateUUEIDExposure;
import org.noise_planet.covadis.scripts.CBS.Write_PostGIS_Settings;
import org.noise_planet.covadis.scripts.JDBCTestCase;

import javax.sql.DataSource;
import java.sql.*;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Minimal PostGIS integration test for {@link AggregateUUEIDExposure}.
 * The test is skipped when POSTGRES_HOST is not defined.
 */
public class TestAggregateUUEIDExposure extends JDBCTestCase {
    static DataSource pgDataSource;

    static final String U1 = "TEST_AGG_U1";
    static final String U2 = "TEST_AGG_U2";
    static final String BAT_A = "TEST_AGG_A";
    static final String BAT_B = "TEST_AGG_B";
    static final String BATCH = "TEST_AGG_BATCH";

    @BeforeAll
    public static void storePGDataSource() throws SQLException {
        String pgHost = System.getenv("POSTGRES_HOST");
        Assumptions.assumeTrue(pgHost != null && !pgHost.isEmpty(),
                "POSTGRES_HOST is not defined, skipping PostGIS test");
        pgDataSource = getPostGISDatasourceFromEnv();
    }

    @BeforeEach
    public void writePgConfigurationInH2MemDb() throws SQLException {
        String pgUser = Optional.ofNullable(System.getenv("POSTGRES_USER")).orElse("noisemodelling");
        String pgPass = Optional.ofNullable(System.getenv("POSTGRES_PASSWORD")).orElse("noisemodelling");
        String pgPort = Optional.ofNullable(System.getenv("POSTGRES_PORT")).orElse("5432");
        String pgDb = Optional.ofNullable(System.getenv("POSTGRES_DB")).orElse("noisemodelling_db");
        String pgHost = Optional.ofNullable(System.getenv("POSTGRES_HOST")).orElse("localhost");
        new Write_PostGIS_Settings().exec(connection, Map.of(
                "pgUser", pgUser,
                "pgPassword", pgPass,
                "pgPort", pgPort,
                "pgDatabase", pgDb,
                "pgHost", pgHost));
    }

    @Test
    public void testAggregateTwoUueid() throws SQLException {
        String outputTable = "cbs_uge_output.expo_global_custom_test_" + System.currentTimeMillis();
        String outputExpoTable = "cbs_uge_output.expo_custom_test_" + System.currentTimeMillis();

        try (Connection pgConnection = pgDataSource.getConnection()) {
            createMinimalSchema(pgConnection);
            cleanTestRows(pgConnection);

            try {
                insertBuildingsAndPopulation(pgConnection);
                insertFacadeRoots(pgConnection);

                Map<String, Object> inputs = new HashMap<>();
                inputs.put("projectionName", "hexa");
                inputs.put("uueids", U1 + "," + U2);
                inputs.put("batch_name", BATCH);
                inputs.put("output_table", outputTable);
                inputs.put("output_expo_table", outputExpoTable);

                new AggregateUUEIDExposure().exec(connection, inputs, new EmptyProgressVisitor());

                try (Statement st = pgConnection.createStatement();
                     ResultSet rs = st.executeQuery(
                             "SELECT * FROM " + outputTable +
                                     " WHERE batch_name = '" + BATCH + "' AND insee_dep = 'ALL'")) {
                    assertTrue(rs.next(), "ALL aggregation row must exist");
                    assertEquals(3000.0, rs.getDouble("total_pop"), 1e-9);
                    assertEquals(expectedHa(), rs.getDouble("ha"), 0.01);
                    assertEquals(expectedHsd(), rs.getDouble("hsd"), 0.01);
                    assertEquals(expectedCpi(), rs.getDouble("cpi"), 1e-9);
                    assertFalse(rs.next(), "A single ALL aggregation row is expected");
                }

                try (Statement st = pgConnection.createStatement();
                     ResultSet rs = st.executeQuery(
                             "SELECT SUM(people) FROM " + outputExpoTable +
                                     " WHERE batch_name = '" + BATCH +
                                     "' AND insee_dep = 'ALL' AND indicetype = 'LD'")) {
                    assertTrue(rs.next());
                    assertEquals(14, rs.getInt(1));
                }
                try (Statement st = pgConnection.createStatement();
                     ResultSet rs = st.executeQuery(
                             "SELECT SUM(people) FROM " + outputExpoTable +
                                     " WHERE batch_name = '" + BATCH +
                                     "' AND insee_dep = 'ALL' AND indicetype = 'LN'")) {
                    assertTrue(rs.next());
                    assertEquals(14, rs.getInt(1));
                }
            } finally {
                cleanTestRows(pgConnection);
                try (Statement st = pgConnection.createStatement()) {
                    st.execute("DROP TABLE IF EXISTS " + outputTable);
                    st.execute("DROP TABLE IF EXISTS " + outputExpoTable);
                }
            }
        }
    }

    private static void createMinimalSchema(Connection pgConnection) throws SQLException {
        try (Statement st = pgConnection.createStatement()) {
            st.execute("CREATE SCHEMA IF NOT EXISTS cbs_uge_input");
            st.execute("CREATE SCHEMA IF NOT EXISTS cbs_uge_output");
            st.execute("""
                    CREATE TABLE IF NOT EXISTS cbs_uge_input.c_batiment_s_hexa (
                        geom3d geometry(MultiPolygonZ,2154),
                        idbat varchar(32),
                        nb_logts_c int4
                    )
                    """);
            st.execute("""
                    CREATE TABLE IF NOT EXISTS cbs_uge_input.c_population_hexa (
                        idbat varchar(32),
                        pop_bat numeric
                    )
                    """);
            st.execute("""
                    CREATE TABLE IF NOT EXISTS cbs_uge_input.c_correspond_batiment_batimentsensible_hexa (
                        idbat varchar(32),
                        iderps varchar(32)
                    )
                    """);
            st.execute("""
                    CREATE TABLE IF NOT EXISTS cbs_uge_input.c_batimentsensible_hexa (
                        iderps varchar(32) PRIMARY KEY,
                        erps_nature varchar(32)
                    )
                    """);
            st.execute("""
                    CREATE TABLE IF NOT EXISTS cbs_uge_output.facade_expo_hexa (
                        the_geom geometry(PointZ,2154),
                        idbat varchar(32),
                        uueid varchar,
                        lden numeric(5,2),
                        ln numeric(5,2)
                    )
                    """);
            st.execute("""
                    CREATE TABLE IF NOT EXISTS cbs_uge_input.nm_departement_2154 (
                        insee_dep varchar(3),
                        the_geom geometry
                    )
                    """);
            st.execute("""
                    CREATE TABLE IF NOT EXISTS cbs_uge_input.cpi (
                        codedept varchar(3),
                        pop_dept numeric,
                        taux_incidence numeric
                    )
                    """);
        }
    }

    private static void insertBuildingsAndPopulation(Connection pgConnection) throws SQLException {
        try (PreparedStatement ps = pgConnection.prepareStatement(
                "INSERT INTO cbs_uge_input.c_batiment_s_hexa (geom3d, idbat, nb_logts_c) " +
                        "VALUES (ST_Multi(ST_GeomFromText(?, 2154)), ?, ?)")) {
            addBuilding(ps, 100, BAT_A, 1);
            addBuilding(ps, 200, BAT_B, 4);
            ps.executeBatch();
        }
        try (PreparedStatement ps = pgConnection.prepareStatement(
                "INSERT INTO cbs_uge_input.c_population_hexa (idbat, pop_bat) VALUES (?, ?)")) {
            ps.setString(1, BAT_A);
            ps.setDouble(2, 4);
            ps.addBatch();
            ps.setString(1, BAT_B);
            ps.setDouble(2, 10);
            ps.addBatch();
            ps.executeBatch();
        }
        try (Statement st = pgConnection.createStatement()) {
            // Virtual departments: building A in T01, building B in T02.
            st.execute("INSERT INTO cbs_uge_input.nm_departement_2154 (insee_dep, the_geom) VALUES " +
                    "('T01', ST_MakeEnvelope(0, -100, 150, 100, 2154)), " +
                    "('T02', ST_MakeEnvelope(150, -100, 300, 100, 2154))");
            // Incidence rates are per 100 000 inhabitants.
            st.execute("INSERT INTO cbs_uge_input.cpi (codedept, pop_dept, taux_incidence) VALUES " +
                    "('T01', 1000, 500), " +
                    "('T02', 2000, 250)");
        }
    }

    private static void addBuilding(PreparedStatement ps, double x, String idbat, int nbLogts)
            throws SQLException {
        ps.setString(1, "POLYGON Z((" + (x - 1) + " 0 0, " + (x + 1) + " 0 0, " +
                (x + 1) + " 1 0, " + (x - 1) + " 1 0, " + (x - 1) + " 0 0))");
        ps.setString(2, idbat);
        ps.setInt(3, nbLogts);
        ps.addBatch();
    }

    private static void insertFacadeRoots(Connection pgConnection) throws SQLException {
        try (PreparedStatement ps = pgConnection.prepareStatement(
                "INSERT INTO cbs_uge_output.facade_expo_hexa (the_geom, idbat, uueid, lden, ln) " +
                        "VALUES (ST_SetSRID(ST_MakePoint(?, ?, 4), 2154), ?, ?, ?, ?)")) {
            // Individual building A: two facade receivers, two UUEID contributions each.
            addFacade(ps, 100, BAT_A, U1, 60, 50);
            addFacade(ps, 100, BAT_A, U2, 60, 50);
            addFacade(ps, 101, BAT_A, U1, 50, 40);
            addFacade(ps, 101, BAT_A, U2, 50, 40);
            // Collective building B: two facade receivers, two UUEID contributions each.
            addFacade(ps, 200, BAT_B, U1, 65, 55);
            addFacade(ps, 200, BAT_B, U2, 65, 55);
            addFacade(ps, 201, BAT_B, U1, 55, 45);
            addFacade(ps, 201, BAT_B, U2, 55, 45);
            ps.executeBatch();
        }
    }

    private static void addFacade(PreparedStatement ps, double x, String idbat, String uueid,
                                  double lden, double ln) throws SQLException {
        ps.setDouble(1, x);
        ps.setDouble(2, 0);
        ps.setString(3, idbat);
        ps.setString(4, uueid);
        ps.setDouble(5, lden);
        ps.setDouble(6, ln);
        ps.addBatch();
    }

    private static void cleanTestRows(Connection pgConnection) throws SQLException {
        try (Statement st = pgConnection.createStatement()) {
            st.execute("DELETE FROM cbs_uge_output.facade_expo_hexa WHERE uueid IN ('" + U1 + "', '" + U2 + "')");
            st.execute("DELETE FROM cbs_uge_input.c_population_hexa WHERE idbat IN ('" + BAT_A + "', '" + BAT_B + "')");
            st.execute("DELETE FROM cbs_uge_input.c_batiment_s_hexa WHERE idbat IN ('" + BAT_A + "', '" + BAT_B + "')");
            st.execute("DELETE FROM cbs_uge_input.c_correspond_batiment_batimentsensible_hexa " +
                    "WHERE idbat IN ('" + BAT_A + "', '" + BAT_B + "')");
            st.execute("DELETE FROM cbs_uge_input.c_batimentsensible_hexa WHERE iderps LIKE 'TEST_AGG%'");
            st.execute("DELETE FROM cbs_uge_input.nm_departement_2154 WHERE insee_dep IN ('T01', 'T02')");
            st.execute("DELETE FROM cbs_uge_input.cpi WHERE codedept IN ('T01', 'T02')");
        }
    }

    // Expected values for the minimal scenario:
    // - Building A (individual, 4 people) in department T01, LD 63.5 dB, LN 53.5 dB
    // - Building B (collective, 10 people) in department T02, LD 68.5 dB, LN 58.5 dB
    // - CPI table: T01 pop=1000, rate=500/100000; T02 pop=2000, rate=250/100000
    // - Total population = 3000 (sum of department populations)
    private static double haFactor(double mid) {
        return (78.9270 - 3.1162 * mid + 0.0342 * mid * mid) / 100.0;
    }

    private static double hsdFactor(double mid) {
        return (19.4312 - 0.9336 * mid + 0.0126 * mid * mid) / 100.0;
    }

    private static double rr(double mid) {
        return mid >= 53.0 ? Math.exp((Math.log(1.08) / 10.0) * (mid - 53.0)) : 1.0;
    }

    private static double expectedHa() {
        return 4.0 * haFactor(63.5) + 10.0 * haFactor(68.5);
    }

    private static double expectedHsd() {
        return 4.0 * hsdFactor(53.5) + 10.0 * hsdFactor(58.5);
    }

    private static double expectedCpi() {
        // T01: building A only, 4 people at LD 63.5 dB, department population 1000.
        double a1 = 4.0 * (rr(63.5) - 1.0);
        double d1 = a1 + 59.0;
        double cpi1 = a1 * 1000.0 / (d1 + 1000.0) * (500.0 / 100000.0);
        // T02: building B only, 10 people at LD 68.5 dB, department population 2000.
        double a2 = 10.0 * (rr(68.5) - 1.0);
        double d2 = a2 + 59.0;
        double cpi2 = a2 * 2000.0 / (d2 + 2000.0) * (250.0 / 100000.0);
        return cpi1 + cpi2;
    }
}
