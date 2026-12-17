package org.noise_planet.covadis.webserver;

import groovy.sql.Sql;
import org.h2gis.api.EmptyProgressVisitor;
import org.h2gis.utilities.JDBCUtilities;
import org.junit.jupiter.api.Test;
import org.noise_planet.covadis.scripts.CBS.ComputePerUUEID;
import org.noise_planet.covadis.scripts.CBS.NoiseSource;
import org.noise_planet.covadis.scripts.JDBCTestCase;
import org.noise_planet.covadis.webserver.utilities.ScriptUtilities;
import org.noise_planet.noisemodelling.scripts.Geometric_Tools.Enrich_DEM_with_rail;
import org.slf4j.LoggerFactory;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import static org.junit.jupiter.api.Assertions.*;

public class TestCBSH2ScriptsSide extends JDBCTestCase {

@Test
    public void testCollectiveExposureUsesStrictUpperHalfMedianRule() throws SQLException {
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE TABLE FACADE_EXPO(THE_GEOM GEOMETRY(POINTZ,2154), IDBAT VARCHAR, PKBAT INTEGER, UUEID VARCHAR, LDEN DOUBLE, LN DOUBLE)");
            stmt.execute("CREATE TABLE BUILDINGS(PK INTEGER PRIMARY KEY, IDBAT VARCHAR, ERPS_NATURE VARCHAR, IDERPS VARCHAR, POP DOUBLE, NB_LOGTS_C INTEGER)");
            stmt.execute("INSERT INTO BUILDINGS VALUES (1, 'BAT1', NULL, NULL, 90, 3)");
            stmt.execute("INSERT INTO FACADE_EXPO VALUES (ST_SetSRID(ST_MakePoint(0, 0, 4), 2154), 'BAT1', 1, 'U1', 60, 60)");
            stmt.execute("INSERT INTO FACADE_EXPO VALUES (ST_SetSRID(ST_MakePoint(1, 0, 4), 2154), 'BAT1', 1, 'U1', 55, 55)");
            stmt.execute("INSERT INTO FACADE_EXPO VALUES (ST_SetSRID(ST_MakePoint(2, 0, 4), 2154), 'BAT1', 1, 'U1', 50, 50)");
        }

        ComputePerUUEID.generateExposureStatisticsByStep(connection, 1.0, 0.001377, 1000);

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM FACADE_EXPO WHERE rank_lden < 0.5")) {
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1));
        }
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM FACADE_EXPO WHERE rank_lden = 0.5")) {
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1));
        }
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM FACADE_EXPO WHERE rank_ln < 0.5")) {
            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1));
        }
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT people FROM EXPOSURE_RANGES WHERE indicetype = 'LD' AND noiselevel_start = 60")) {
            assertTrue(rs.next());
            assertEquals(90.0, rs.getDouble("people"), 0.01);
        }
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT people FROM EXPOSURE_RANGES WHERE indicetype = 'LD' AND noiselevel_start = 55")) {
            assertTrue(rs.next());
            assertEquals(0.0, rs.getDouble("people"), 0.01);
        }
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT people FROM EXPOSURE_RANGES WHERE indicetype = 'LN' AND noiselevel_start = 60")) {
            assertTrue(rs.next());
            assertEquals(90.0, rs.getDouble("people"), 0.01);
        }
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT people FROM EXPOSURE_RANGES WHERE indicetype = 'LN' AND noiselevel_start = 55")) {
            assertTrue(rs.next());
            assertEquals(0.0, rs.getDouble("people"), 0.01);
        }
    }

    @Test
    public void testGenerateExposureStatisticsFromFacadeExpo() throws SQLException {
        try(Statement stmt = connection.createStatement()) {
            stmt.execute("RUNSCRIPT FROM '" + Objects.requireNonNull(TestCBSH2ScriptsSide.class.getResource("testGenerateExposureStatisticsFromFacadeExpo.sql")).getFile() + "'");
        }

        ComputePerUUEID.generateExposureStatisticsFromFacadeExpo(connection, 0.001377, 500000);

        // Check peoples on single dwelling
        try(Statement stmt = connection.createStatement();
            ResultSet rs = stmt.executeQuery("SELECT PEOPLE, DWELLINGS FROM EXPO where noiselevel='Lden6064'");) {
            assertTrue(rs.next());
            assertEquals(2, rs.getInt("PEOPLE"));
            assertEquals(1, rs.getInt("DWELLINGS"));
        }
        try(Statement stmt = connection.createStatement();
            ResultSet rs = stmt.executeQuery("SELECT PEOPLE, DWELLINGS FROM EXPO where noiselevel='Lnight5559'");) {
            assertTrue(rs.next());
            assertEquals(2, rs.getInt("PEOPLE"));
            assertEquals(1, rs.getInt("DWELLINGS"));
        }
        // I set a building with 65 peoples in 32 dwellings all exposed at night at the level 53 dB
        try(Statement stmt = connection.createStatement();
            ResultSet rs = stmt.executeQuery("SELECT PEOPLE, DWELLINGS FROM EXPO where noiselevel='Lnight5054'");) {
            assertTrue(rs.next());
            assertEquals(65, rs.getInt("PEOPLE"));
            assertEquals(32, rs.getInt("DWELLINGS"));
        }
        // Hospital exposed to Lden5559
        try(Statement stmt = connection.createStatement();
            ResultSet rs = stmt.executeQuery("SELECT HOSPITALS FROM EXPO where noiselevel='Lden5559'");) {
            assertTrue(rs.next());
            assertEquals(1, rs.getInt("HOSPITALS"));
        }
        // Schools exposed to Lden6064
        try(Statement stmt = connection.createStatement();
            ResultSet rs = stmt.executeQuery("SELECT SCHOOLS FROM EXPO where noiselevel='Lden6064'");) {
            assertTrue(rs.next());
            assertEquals(1, rs.getInt("SCHOOLS"));
        }
        // Hospital exposed to Lnight5054
        try(Statement stmt = connection.createStatement();
            ResultSet rs = stmt.executeQuery("SELECT HOSPITALS FROM EXPO where noiselevel='Lnight5054'");) {
            assertTrue(rs.next());
            assertEquals(1, rs.getInt("HOSPITALS"));
        }
        // Schools exposed to Lnight5559
        try(Statement stmt = connection.createStatement();
            ResultSet rs = stmt.executeQuery("SELECT SCHOOLS FROM EXPO where noiselevel='Lnight5559'");) {
            assertTrue(rs.next());
            assertEquals(1, rs.getInt("SCHOOLS"));
        }

        // Health exposure bands start at 55 dB Lden and 50 dB Lnight
        try(Statement stmt = connection.createStatement();
            ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM EXPO WHERE noiselevel IN ('Lden3539', 'Lden5054', 'Lnight3034', 'Lnight4549')");) {
            assertTrue(rs.next());
            assertEquals(0, rs.getInt(1));
        }
        try(Statement stmt = connection.createStatement();
            ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM EXPOSURE_RANGES WHERE (indicetype = 'LD' AND noiselevel_start < 55) OR (indicetype = 'LN' AND noiselevel_start < 50)");) {
            assertTrue(rs.next());
            assertEquals(0, rs.getInt(1));
        }

        //EXPO_GLOBAL
        try(Statement stmt = connection.createStatement();
            ResultSet rs = stmt.executeQuery("SELECT HA, HSD, CPI FROM EXPO_GLOBAL");) {
            assertTrue(rs.next());
            assertEquals(12.88, rs.getDouble("HA"), 0.01);
            assertEquals(3.76, rs.getDouble("HSD"), 0.01);
            assertEquals(0.00738, rs.getDouble("CPI"), 0.00001);
        }


    }


    @Test
    public void testComputeCardiacIschemiaHsdHa() throws SQLException {
        // Compare expected computed results

        try(Statement stmt = connection.createStatement()) {
            stmt.execute("RUNSCRIPT FROM '" + Objects.requireNonNull(TestCBSH2ScriptsSide.class.getResource("testGenerateHealthStatistics.sql")).getFile() + "'");
        }

        ComputePerUUEID.generateHealthStatistics(connection, 0.001377, 500000);

        LoggerFactory.getLogger(TestCBSH2ScriptsSide.class).info(
                ScriptUtilities.formatSqlQueryResult(new Sql(connection), "SELECT * FROM EXPOSURE_RANGES", 120));
        LoggerFactory.getLogger(TestCBSH2ScriptsSide.class).info(
                ScriptUtilities.formatSqlQueryResult(new Sql(connection), "SELECT * FROM EXPO_GLOBAL", 120));
        // table EXPO_GLOBAL expected values
        try(Statement stmt = connection.createStatement();
            ResultSet rs = stmt.executeQuery("SELECT CPI, HA, HSD FROM EXPO_GLOBAL")) {
            assertTrue(rs.next());
            // Expected value extracted from the Acoucité computation sheet
            assertEquals(30.3107871703154, rs.getFloat("CPI"), 0.01);
            assertEquals(57482.775, rs.getFloat("HA"), 0.01);
            assertEquals(13454.849, rs.getFloat("HSD"), 0.01);
            assertFalse(rs.next());
        }
    }

    @Test
    public void testComputeRailHealthStatistics() throws SQLException {
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("RUNSCRIPT FROM '" + Objects.requireNonNull(TestCBSH2ScriptsSide.class.getResource("testGenerateHealthStatistics.sql")).getFile() + "'");
        }

        ComputePerUUEID.generateHealthStatistics(connection, 0.001377, 500000, NoiseSource.CONVENTIONAL_TRAIN);

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT CPI, HA, HSD FROM EXPO_GLOBAL")) {
            assertTrue(rs.next());
            assertNull(rs.getObject("CPI"));
            assertEquals(66667.4525, rs.getDouble("HA"), 0.01);
            assertEquals(27247.7045, rs.getDouble("HSD"), 0.01);
            assertFalse(rs.next());
        }
    }

    @Test
    public void testComputeRoadHealthStatisticsWithoutCpi() throws SQLException {
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("RUNSCRIPT FROM '" + Objects.requireNonNull(TestCBSH2ScriptsSide.class.getResource("testGenerateHealthStatistics.sql")).getFile() + "'");
        }

        ComputePerUUEID.generateHealthStatistics(connection, 0.001377, 500000, NoiseSource.ROAD, false);

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT CPI, HA, HSD, TOTAL_POP FROM EXPO_GLOBAL")) {
            assertTrue(rs.next());
            assertNull(rs.getObject("CPI"));
            assertNull(rs.getObject("TOTAL_POP"));
            assertEquals(57482.775, rs.getFloat("HA"), 0.01);
            assertEquals(13454.849, rs.getFloat("HSD"), 0.01);
            assertFalse(rs.next());
        }
    }

    @Test
    public void testGenerateBuildingsFacadeExpoUsesOriginalDelaunayOffset() throws SQLException {
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE TABLE RECEIVERS_DELAUNAY(PK INTEGER PRIMARY KEY, THE_GEOM GEOMETRY(POINTZ,2154))");
            stmt.execute("CREATE TABLE RECEIVERS(PK INTEGER PRIMARY KEY, THE_GEOM GEOMETRY(POINTZ,2154))");
            stmt.execute("CREATE TABLE RECEIVERS_BUILDINGS(PK INTEGER PRIMARY KEY, THE_GEOM GEOMETRY(POINTZ,2154), BUILD_PK INTEGER)");
            stmt.execute("CREATE TABLE BUILDINGS(PK INTEGER PRIMARY KEY, IDBAT VARCHAR, THE_GEOM GEOMETRY(POINTZ,2154))");
            stmt.execute("CREATE TABLE RECEIVERS_LEVEL_MERGED(THE_GEOM GEOMETRY(POINTZ,2154), IDRECEIVER INTEGER, PERIOD VARCHAR, LAEQ NUMERIC(5,2))");
            stmt.execute("CREATE TABLE RECEIVERS_OFFSET(last_delaunay INTEGER)");
            for (int i = 1; i <= 10; i++) {
                stmt.execute("INSERT INTO RECEIVERS_DELAUNAY VALUES (" + i +
                        ", ST_SetSRID(ST_MakePoint(" + i + ", 0, 4), 2154))");
            }
            // Reproduce keepOnlyReceiversInDepartment deleting the highest Delaunay PK.
            stmt.execute("DELETE FROM RECEIVERS_DELAUNAY WHERE PK = 10");
            // Original offset captured before the deletion.
            stmt.execute("INSERT INTO RECEIVERS_OFFSET VALUES (10)");
            stmt.execute("INSERT INTO RECEIVERS_BUILDINGS VALUES (1, ST_SetSRID(ST_MakePoint(100,0,4),2154), 1)");
            stmt.execute("INSERT INTO RECEIVERS_BUILDINGS VALUES (2, ST_SetSRID(ST_MakePoint(200,0,4),2154), 2)");
            stmt.execute("INSERT INTO RECEIVERS_BUILDINGS VALUES (3, ST_SetSRID(ST_MakePoint(300,0,4),2154), 3)");
            stmt.execute("INSERT INTO BUILDINGS VALUES (1, 'BAT1', ST_SetSRID(ST_MakePoint(100,0,4),2154))");
            stmt.execute("INSERT INTO BUILDINGS VALUES (2, 'BAT2', ST_SetSRID(ST_MakePoint(200,0,4),2154))");
            stmt.execute("INSERT INTO BUILDINGS VALUES (3, 'BAT3', ST_SetSRID(ST_MakePoint(300,0,4),2154))");
            // Building receivers inserted with the original offset (10): PK 11, 12, 13.
            stmt.execute("INSERT INTO RECEIVERS VALUES (11, ST_SetSRID(ST_MakePoint(100,0,4),2154))");
            stmt.execute("INSERT INTO RECEIVERS VALUES (12, ST_SetSRID(ST_MakePoint(200,0,4),2154))");
            stmt.execute("INSERT INTO RECEIVERS VALUES (13, ST_SetSRID(ST_MakePoint(300,0,4),2154))");
            stmt.execute("INSERT INTO RECEIVERS_LEVEL_MERGED VALUES (ST_SetSRID(ST_MakePoint(100,0,4),2154), 11, 'DEN', 55.0)");
            stmt.execute("INSERT INTO RECEIVERS_LEVEL_MERGED VALUES (ST_SetSRID(ST_MakePoint(200,0,4),2154), 12, 'DEN', 55.0)");
            stmt.execute("INSERT INTO RECEIVERS_LEVEL_MERGED VALUES (ST_SetSRID(ST_MakePoint(300,0,4),2154), 13, 'DEN', 55.0)");
        }

        ComputePerUUEID.generateBuildingsFacadeExpo(connection);

        Map<Integer, String> idbatByReceiver = new HashMap<>();
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("""
                     SELECT R.PK, F.IDBAT
                     FROM RECEIVERS R
                     INNER JOIN FACADE_EXPO F ON ST_Equals(R.THE_GEOM, F.THE_GEOM)
                     """)) {
            while (rs.next()) {
                idbatByReceiver.put(rs.getInt("PK"), rs.getString("IDBAT"));
            }
        }
        assertEquals("BAT1", idbatByReceiver.get(11));
        assertEquals("BAT2", idbatByReceiver.get(12));
        assertEquals("BAT3", idbatByReceiver.get(13));
    }

@Test
    public void testErpExcludedFromResidentialExposureAndCountedByIderps() throws SQLException {
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("CREATE TABLE FACADE_EXPO(THE_GEOM GEOMETRY(POINTZ,2154), IDBAT VARCHAR, PKBAT INTEGER, UUEID VARCHAR, LDEN DOUBLE, LN DOUBLE)");
            stmt.execute("CREATE TABLE BUILDINGS(PK INTEGER PRIMARY KEY, IDBAT VARCHAR, ERPS_NATURE VARCHAR, IDERPS VARCHAR, POP DOUBLE, NB_LOGTS_C INTEGER)");
            stmt.execute("INSERT INTO BUILDINGS VALUES (1, 'RES1', NULL, NULL, 100, 2)");
            stmt.execute("INSERT INTO BUILDINGS VALUES (2, 'ERP_H1A', 'santé et social', 'H1', 50, 2)");
            stmt.execute("INSERT INTO BUILDINGS VALUES (3, 'ERP_H1B', 'santé et social', 'H1', 20, 1)");
            stmt.execute("INSERT INTO BUILDINGS VALUES (4, 'ERP_S1', 'Enseignement', 'S1', 30, 1)");
            stmt.execute("INSERT INTO FACADE_EXPO VALUES (ST_SetSRID(ST_MakePoint(0, 0, 4), 2154), 'RES1', 1, 'U1', 60, 60)");
            stmt.execute("INSERT INTO FACADE_EXPO VALUES (ST_SetSRID(ST_MakePoint(1, 0, 4), 2154), 'RES1', 1, 'U1', 50, 50)");
            stmt.execute("INSERT INTO FACADE_EXPO VALUES (ST_SetSRID(ST_MakePoint(2, 0, 4), 2154), 'ERP_H1A', 2, 'U1', 60, 60)");
            stmt.execute("INSERT INTO FACADE_EXPO VALUES (ST_SetSRID(ST_MakePoint(3, 0, 4), 2154), 'ERP_H1B', 3, 'U1', 60, 60)");
            stmt.execute("INSERT INTO FACADE_EXPO VALUES (ST_SetSRID(ST_MakePoint(4, 0, 4), 2154), 'ERP_S1', 4, 'U1', 60, 60)");
        }

        ComputePerUUEID.generateExposureStatisticsByStep(connection, 1.0, 0.001377, 1000);

        for (String indicetype : new String[]{"LD", "LN"}) {
            try (Statement stmt = connection.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT people, dwellings, hospitals, schools FROM EXPOSURE_RANGES WHERE indicetype = '" + indicetype + "' AND noiselevel_start = 60")) {
                assertTrue(rs.next());
                assertEquals(100.0, rs.getDouble("people"), 0.01);
                assertEquals(2.0, rs.getDouble("dwellings"), 0.01);
                assertEquals(1, rs.getInt("hospitals"));
                assertEquals(1, rs.getInt("schools"));
            }
        }
    }

}
