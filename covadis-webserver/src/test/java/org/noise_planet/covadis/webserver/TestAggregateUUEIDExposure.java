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
    static final String BAT_ERP1 = "TEST_AGG_ERP1";
    static final String BAT_ERP2 = "TEST_AGG_ERP2";
    static final String BAT_SCHOOL = "TEST_AGG_SCHOOL";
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
                                     " WHERE batch_name = '" + BATCH + "'")) {
                    assertTrue(rs.next(), "ALL aggregation row must exist");
                    assertEquals(14.0, rs.getDouble("total_pop"), 1e-9);
                    assertEquals(expectedHa(), rs.getDouble("ha"), 0.01);
                    assertEquals(expectedHsd(), rs.getDouble("hsd"), 0.01);
                    assertFalse(rs.next(), "A single ALL aggregation row is expected");
                }

                try (Statement st = pgConnection.createStatement();
                     ResultSet rs = st.executeQuery(
                             "SELECT SUM(people) FROM " + outputExpoTable +
                                     " WHERE batch_name = '" + BATCH +
                                     "' AND indicetype = 'LD'")) {
                    assertTrue(rs.next());
                    assertEquals(14, rs.getInt(1));
                }
                try (Statement st = pgConnection.createStatement();
                     ResultSet rs = st.executeQuery(
                             "SELECT SUM(people) FROM " + outputExpoTable +
                                     " WHERE batch_name = '" + BATCH +
                                     "' AND indicetype = 'LN'")) {
                    assertTrue(rs.next());
                    assertEquals(14, rs.getInt(1));
                }
                try (Statement st = pgConnection.createStatement();
                     ResultSet rs = st.executeQuery(
                             "SELECT SUM(hospitals), SUM(schools) FROM " + outputExpoTable +
                                     " WHERE batch_name = '" + BATCH +
                                     "' AND indicetype = 'LD'")) {
                    assertTrue(rs.next());
                    assertEquals(1, rs.getInt(1));
                    assertEquals(1, rs.getInt(2));
                }
                try (Statement st = pgConnection.createStatement();
                     ResultSet rs = st.executeQuery(
                             "SELECT SUM(hospitals), SUM(schools) FROM " + outputExpoTable +
                                     " WHERE batch_name = '" + BATCH +
                                     "' AND indicetype = 'LN'")) {
                    assertTrue(rs.next());
                    assertEquals(1, rs.getInt(1));
                    assertEquals(1, rs.getInt(2));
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
                        nb_logts_c int4,
                        annee varchar(4),
                        refprod varchar(9)
                    )
                    """);
            st.execute("""
                    CREATE TABLE IF NOT EXISTS cbs_uge_input.c_population_hexa (
                        idbat varchar(32),
                        pop_bat numeric,
                        annee varchar(4),
                        refprod varchar(9)
                    )
                    """);
            st.execute("""
                    CREATE TABLE IF NOT EXISTS cbs_uge_input.c_correspond_batiment_batimentsensible_hexa (
                        idbat varchar(32),
                        iderps varchar(32),
                        annee varchar(4),
                        refprod varchar(9)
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
        }
    }

    private static void insertBuildingsAndPopulation(Connection pgConnection) throws SQLException {
        try (PreparedStatement ps = pgConnection.prepareStatement(
                "INSERT INTO cbs_uge_input.c_batiment_s_hexa (geom3d, idbat, nb_logts_c, annee, refprod) " +
                        "VALUES (ST_Multi(ST_GeomFromText(?, 2154)), ?, ?, '2023', '130018310')")) {
            addBuilding(ps, 100, BAT_A, 1);
            addBuilding(ps, 200, BAT_B, 4);
            addBuilding(ps, 250, BAT_ERP1, 2);
            addBuilding(ps, 260, BAT_ERP2, 1);
            addBuilding(ps, 270, BAT_SCHOOL, 1);
            ps.executeBatch();
        }
        try (PreparedStatement ps = pgConnection.prepareStatement(
                "INSERT INTO cbs_uge_input.c_population_hexa (idbat, pop_bat, annee, refprod) " +
                        "VALUES (?, ?, '2023', '130018310')")) {
            ps.setString(1, BAT_A);
            ps.setDouble(2, 4);
            ps.addBatch();
            ps.setString(1, BAT_B);
            ps.setDouble(2, 10);
            ps.addBatch();
            ps.setString(1, BAT_ERP1);
            ps.setDouble(2, 5);
            ps.addBatch();
            ps.setString(1, BAT_ERP2);
            ps.setDouble(2, 7);
            ps.addBatch();
            ps.setString(1, BAT_SCHOOL);
            ps.setDouble(2, 9);
            ps.addBatch();
            ps.executeBatch();
        }
        // Older millésime rows must be ignored by the aggregation.
        try (Statement st = pgConnection.createStatement()) {
            st.execute("INSERT INTO cbs_uge_input.c_batiment_s_hexa (geom3d, idbat, nb_logts_c, annee, refprod) " +
                    "VALUES (ST_Multi(ST_GeomFromText('POLYGON Z((199 0 0, 201 0 0, 201 1 0, 199 1 0, 199 0 0))', 2154)), " +
                    "'" + BAT_B + "', 1, '2000', '000000000')");
            st.execute("INSERT INTO cbs_uge_input.c_population_hexa (idbat, pop_bat, annee, refprod) " +
                    "VALUES ('" + BAT_B + "', 999, '2000', '000000000')");
        }
        try (Statement st = pgConnection.createStatement()) {
            // Virtual departments: building A in T01, building B in T02.
            st.execute("INSERT INTO cbs_uge_input.nm_departement_2154 (insee_dep, the_geom) VALUES " +
                    "('T01', ST_MakeEnvelope(0, -100, 150, 100, 2154)), " +
                    "('T02', ST_MakeEnvelope(150, -100, 300, 100, 2154))");
            st.execute("INSERT INTO cbs_uge_input.c_batimentsensible_hexa (iderps, erps_nature) VALUES " +
                    "('TEST_AGG_H1', 'santé et social'), ('TEST_AGG_S1', 'Enseignement')");
            st.execute("INSERT INTO cbs_uge_input.c_correspond_batiment_batimentsensible_hexa (idbat, iderps) VALUES " +
                    "('TEST_AGG_ERP1', 'TEST_AGG_H1'), ('TEST_AGG_ERP2', 'TEST_AGG_H1'), " +
                    "('TEST_AGG_SCHOOL', 'TEST_AGG_S1')");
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
            // ERP buildings must not contribute to residential people/dwellings.
            addFacade(ps, 250, BAT_ERP1, U1, 65, 55);
            addFacade(ps, 251, BAT_ERP1, U1, 55, 45);
            addFacade(ps, 260, BAT_ERP2, U1, 65, 55);
            addFacade(ps, 270, BAT_SCHOOL, U1, 60, 50);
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
            String buildingFilter = "'" + BAT_A + "', '" + BAT_B + "', '" + BAT_ERP1 + "', '" + BAT_ERP2 + "', '" + BAT_SCHOOL + "'";
            st.execute("DELETE FROM cbs_uge_input.c_population_hexa WHERE idbat IN (" + buildingFilter + ")");
            st.execute("DELETE FROM cbs_uge_input.c_batiment_s_hexa WHERE idbat IN (" + buildingFilter + ")");
            st.execute("DELETE FROM cbs_uge_input.c_correspond_batiment_batimentsensible_hexa " +
                    "WHERE idbat IN (" + buildingFilter + ")");
            st.execute("DELETE FROM cbs_uge_input.c_batimentsensible_hexa WHERE iderps LIKE 'TEST_AGG%'");
            st.execute("DELETE FROM cbs_uge_input.nm_departement_2154 WHERE insee_dep IN ('T01', 'T02')");
        }
    }

    // Expected values for the minimal scenario:
    // - Building A (individual, 4 people) in department T01, LD 63.5 dB, LN 53.5 dB
    // - Building B (collective, 10 people) in department T02, LD 68.5 dB, LN 58.5 dB
    // - Total population = 14 (sum of the selected buildings)
    private static double haFactor(double mid) {
        return (78.9270 - 3.1162 * mid + 0.0342 * mid * mid) / 100.0;
    }

    private static double hsdFactor(double mid) {
        return (19.4312 - 0.9336 * mid + 0.0126 * mid * mid) / 100.0;
    }

    private static double expectedHa() {
        return 4.0 * haFactor(63.5) + 10.0 * haFactor(68.5);
    }

    private static double expectedHsd() {
        return 4.0 * hsdFactor(53.5) + 10.0 * hsdFactor(58.5);
    }
}
