package org.noise_planet.covadis.webserver;


import com.bedatadriven.jackson.datatype.jts.JtsModule;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import groovy.sql.Sql;
import org.h2.util.ScriptReader;
import org.h2.util.StringUtils;
import org.h2.util.geometry.EWKTUtils;
import org.h2.util.geometry.JTSUtils;
import org.h2.value.ValueBoolean;
import org.h2gis.api.EmptyProgressVisitor;
import org.h2gis.functions.io.shp.SHPRead;
import org.h2gis.utilities.GeometryMetaData;
import org.h2gis.utilities.GeometryTableUtilities;
import org.h2gis.utilities.JDBCUtilities;
import org.h2gis.utilities.TableLocation;
import org.h2gis.utilities.dbtypes.DBTypes;
import org.junit.jupiter.api.*;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.noise_planet.covadis.scripts.CBS.*;
import org.noise_planet.covadis.scripts.JDBCTestCase;
import org.noise_planet.covadis.scripts.Slurm.Write_HPC_Settings;
import org.noise_planet.covadis.webserver.database.PostGISUtilities;
import org.noise_planet.covadis.webserver.slurm.SlurmConfig;
import org.noise_planet.covadis.webserver.utilities.ScriptUtilities;
import org.noise_planet.noisemodelling.pathfinder.profilebuilder.ProfileBuilder;
import org.noise_planet.noisemodelling.pathfinder.utils.geometry.CoordinateMixin;
import org.noise_planet.noisemodelling.pathfinder.utils.profiler.RootProgressVisitor;
import org.noise_planet.noisemodelling.propagation.cnossos.CnossosAttenuationOutput;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.io.*;
import java.math.BigDecimal;
import java.net.URL;
import java.sql.*;
import java.util.*;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Test execution of the CBS scripts using a subset of the data extracted from the Plamade PostgreSQL database
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
public class TestCBSScript extends JDBCTestCase {
    static DataSource pgDataSource;
    boolean forceRecreateData = true;
    Logger logger = LoggerFactory.getLogger(TestCBSScript.class);


    @BeforeAll
    public static void storePGDataSource() throws SQLException {
        assumePostGISAvailable();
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
        assertTrue(JDBCUtilities.tableExists(connection, "POSTGIS_CONFIGURATION"));
    }

    @AfterAll
    public static void closePGConnection() throws SQLException {
        if (pgDataSource instanceof Closeable) {
            try {
                ((Closeable) pgDataSource).close();
            } catch (IOException e) {
                // ignore
            }
            pgDataSource = null;
        }
    }

    private static void assumePostGISAvailable() {
        String pgHost = System.getenv("POSTGRES_HOST");
        Assumptions.assumeTrue(pgHost != null && !pgHost.isEmpty(), "POSTGRES_HOST is not defined, skipping PostGIS test");
    }

    private static void runSqlFile(Connection pgConnection, String sqlPath) throws IOException, SQLException {
        URL scriptUrl = TestCBSScript.class.getResource(sqlPath);
        // Read content
        String file = scriptUrl.getFile();
        if(file == null) {
            throw new IOException("File not found: " + sqlPath);
        }
        if(file.endsWith(".zip"))
        {
            // Handle ZIP file
            try(ZipInputStream zipInputStream = new ZipInputStream(new FileInputStream(file))) {
                ZipEntry entry = zipInputStream.getNextEntry();
                while (entry != null) {
                    // Process sql file
                    if(!entry.isDirectory()) {
                        String sql = new String(zipInputStream.readAllBytes());
                        executeScript(pgConnection, sql);
                    }
                    entry = zipInputStream.getNextEntry();
                }
            }
        } else {
            try (FileReader fileReader = new FileReader(file)){
                String sql = fileReader.readAllAsString();
                executeScript(pgConnection, sql);
            }
        }
    }

    private static void executeScript(Connection connection, String script) throws SQLException {

        ScriptReader scriptReader = new ScriptReader(new StringReader(script));
        scriptReader.setSkipRemarks(true);

        String statement = scriptReader.readStatement();
        Statement stmt = connection.createStatement();
        while (statement != null && !StringUtils.isWhitespaceOrEmpty(statement)) {
            stmt.execute(statement);
            statement = scriptReader.readStatement();
        }
    }

    @Test
    @Order(1)
    public void initDb() throws SQLException, IOException {
        assumePostGISAvailable();
        try (Connection pgConnection = pgDataSource.getConnection()) {
            // Check if the schema cbs_uge_output exists:
            Statement statement = pgConnection.createStatement();
            try (ResultSet rs = statement.executeQuery("SELECT * FROM information_schema.schemata WHERE schema_name = 'cbs_uge_input'")) {
                if (forceRecreateData || !rs.next()) {
                    // Schema does not exist
                    logger.info("Creating database tables...");
                    long start = System.currentTimeMillis();
                    runSqlFile(pgConnection, "database/cbs_structure.sql");
                    runSqlFile(pgConnection, "database/nm_conf.sql");
                    runSqlFile(pgConnection, "database/c_batiment_s_hexa.sql.zip");
                    runSqlFile(pgConnection, "database/n_routier_troncon_l_hexa.sql.zip");
                    runSqlFile(pgConnection, "database/n_routier_trafic_hexa.sql.zip");
                    runSqlFile(pgConnection, "database/n_routier_vitesse_hexa.sql.zip");
                    runSqlFile(pgConnection, "database/nm_stations_hexa.sql.zip");
                    runSqlFile(pgConnection, "database/c_population_hexa.sql.zip");
                    runSqlFile(pgConnection, "database/c_correspond_batiment_batimentsensible_hexa.sql");
                    runSqlFile(pgConnection, "database/n_routier_protection_acoustique_hexa.sql");
                    runSqlFile(pgConnection, "database/c_naturesol_hexa.sql.zip");
                    runSqlFile(pgConnection, "database/tiny_d091.sql.zip");
                    runSqlFile(pgConnection, "database/n_ligne_orographique_bdt_000_2023.sql.zip");
                    runSqlFile(pgConnection, "database/n_troncon_hydrographique_bdt_000_2023.sql.zip");
                    runSqlFile(pgConnection, "database/nm_nuts.sql.zip");
                    runSqlFile(pgConnection, "database/c_batimentsensible_hexa.sql");
                    runSqlFile(pgConnection, "database/nm_departement_2154.sql.zip");
                    runSqlFile(pgConnection, "database/n_ferroviaire_ligne.sql.zip");
                    runSqlFile(pgConnection, "database/n_ferroviaire_trafic.sql.zip");
                    runSqlFile(pgConnection, "database/n_ferroviaire_troncon_l.sql.zip");
                    runSqlFile(pgConnection, "database/n_ferroviaire_tunnel.sql");
                    runSqlFile(pgConnection, "database/n_ferroviaire_vitesse.sql.zip");
                    runSqlFile(pgConnection, "database/n_ferroviaire_protection_acoust.sql");
                    runSqlFile(pgConnection, "database/cpi.sql.zip");
                    // Extract DEM data from tiny wkb
                    statement.execute("""
                                      INSERT INTO bd_alti.d091 (the_geom)
                                      SELECT d.geom
                                      FROM bd_alti.tiny_d091 s
                                      CROSS JOIN LATERAL (
                                        SELECT (dd).geom AS geom
                                        FROM ST_DumpPoints(ST_GeomFromTWKB(s.chunk_twkb)) AS dd
                                      ) AS d;
                                      DROP TABLE bd_alti.tiny_d091;
                                      """);
                    // Keep only one meteo station in order to have common results between department and UUEID computation test
                    statement.execute("DELETE FROM cbs_uge_input.nm_stations_hexa WHERE id_station <> 226");
                    // Duplicate on 028 to check for removal of duplicate DEM points
                    statement.execute("INSERT INTO bd_alti.d028 (id, the_geom) select id, the_geom from bd_alti.d091;");
                    // Set population to the nearest building from the emission road to have a result even with a low max propagation distance
                    assertEquals(1, statement.executeUpdate("update \"cbs_uge_input\".\"c_population_hexa\" set idbat = 'BAT2023130018310.20548588' where idbat = 'BAT2023130018310.1203369';"));
                    assertEquals(1, statement.executeUpdate("update \"cbs_uge_input\".\"c_batiment_s_hexa\" set nb_logts_c = 1 where idbat = 'BAT2023130018310.20548588';"));
                    // Update another building (was industrial) set it as multiple residential
                    assertEquals(1, statement.executeUpdate("update \"cbs_uge_input\".\"c_batiment_s_hexa\" set nb_logts_c = 4 where idbat = 'BAT2023130018310.1268609';"));
                    assertEquals(1, statement.executeUpdate("INSERT INTO cbs_uge_input.c_population_hexa (idpop,annee,codedept,refprod,idbat,pop_orig,pop_bat) VALUES ('POP2023130018310.1268609','2023','078','130018310','BAT2023130018310.1268609','insee iris et pmenp20 comm + ff', 12);"));
                    // Use this building BAT2023130018310.1203408 near the road as school (use the school data from BAT2023130018310.1203316 )
                    assertEquals(1, statement.executeUpdate("UPDATE cbs_uge_input.c_correspond_batiment_batimentsensible_hexa SET idbat = 'BAT2023130018310.1203408' WHERE idbat = 'BAT2023130018310.20548432';"));
                    assertEquals(1, statement.executeUpdate("UPDATE cbs_uge_input.c_correspond_batiment_batimentsensible_hexa SET geom3d = (SELECT geom3d from cbs_uge_input.c_batiment_s_hexa bh WHERE idbat = 'BAT2023130018310.1203408') WHERE idbat = 'BAT2023130018310.1203408';"));
                    logger.info("Database tables created in {}ms", System.currentTimeMillis() - start);
                }
            }
        }
    }

    @Test
    @Order(2)
    public void testGenerateRoadSource() throws SQLException {
        assumePostGISAvailable();
        ScriptUtilities.execScript(new Generate_roads_sources(), connection, Map.of("projectionName", "hexa"));
        try(Connection pgConnection = pgDataSource.getConnection()) {
            assertEquals(20, JDBCUtilities.getRowCount(pgConnection, "cbs_uge_output.routier_trafic_hexa"));
            assertEquals(20, JDBCUtilities.getRowCount(pgConnection, "cbs_uge_output.routier_emission_hexa"));
        }
    }

    @Test
    @Order(3)
    public void testCopyPostGISToH2Database() throws SQLException {
        assumePostGISAvailable();

        try (Connection pgConnection = pgDataSource.getConnection();
             Statement statement = pgConnection.createStatement();
             ResultSet resultSet = statement.executeQuery("SELECT * FROM cbs_uge_input.c_batiment_s_hexa")) {
            PostGISUtilities.copyResultSetToDatabase(pgConnection, resultSet, connection, "BUILDINGS", true, 5);
        }
        assertTrue(JDBCUtilities.tableExists(connection, "BUILDINGS"));
        assertEquals(2239, JDBCUtilities.getRowCount(connection, "BUILDINGS"));
        GeometryMetaData metaData =
                GeometryTableUtilities.getMetaData(connection, "BUILDINGS", "GEOM3D");
        assertNotNull(metaData);
        assertEquals("GEOMETRY(MULTIPOLYGONZ,2154)", metaData.getSQL());
    }

    @Test
    @Order(3)
    public void testCopyPostGISToH2DatabaseWithPk() throws SQLException {
        assumePostGISAvailable();

        try (Connection pgConnection = pgDataSource.getConnection();
             Statement statement = pgConnection.createStatement();
             ResultSet resultSet = statement.executeQuery("SELECT * FROM cbs_uge_output.routier_emission_hexa")) {
            PostGISUtilities.copyResultSetToDatabase(pgConnection, resultSet, connection, "ROUTES", true, 5);
        }
        assertTrue(JDBCUtilities.tableExists(connection, "ROUTES"));
        assertEquals(20, JDBCUtilities.getRowCount(connection, "ROUTES"));
        assertEquals(1, JDBCUtilities.getIntegerPrimaryKey(connection, TableLocation.parse("ROUTES", DBTypes.H2)));
    }
    @Test
    @Order(3)
    public void testCopyH2ToPostGISDatabaseWithPk() throws SQLException, IOException {
        assumePostGISAvailable();
        URL url = TestCBSScript.class.getResource("buildings.shp");
        assertNotNull(url);
        SHPRead.importTable(connection, url.getFile(),"BUILDINGS" , ValueBoolean.TRUE);
        try (Connection pgConnection = pgDataSource.getConnection()) {
            try (Statement statement = connection.createStatement();
                 ResultSet resultSet = statement.executeQuery("SELECT * FROM BUILDINGS")) {
                PostGISUtilities.copyResultSetToDatabase(connection, resultSet, pgConnection, "BUILDINGS", true, 5);
            }
            assertTrue(JDBCUtilities.tableExists(pgConnection, "BUILDINGS"));
            assertEquals(JDBCUtilities.getRowCount(connection, "BUILDINGS"), JDBCUtilities.getRowCount(pgConnection, "BUILDINGS"));
            assertEquals(1, JDBCUtilities.getIntegerPrimaryKey(pgConnection, TableLocation.parse("BUILDINGS", DBTypes.POSTGIS)));
        }
    }

    @Test
    @Order(3)
    public void testCopyPostGISToH2PreservesDecimals() throws SQLException {
        assumePostGISAvailable();

        String pgTableName = "temp_test_numeric_precision";
        String h2TableName = "TEST_NUMERIC_PRECISION";

        try (Connection pgConnection = pgDataSource.getConnection();
             Statement pgStatement = pgConnection.createStatement()) {

            // 1. Create a dummy table on PostgreSQL testing both:
            //    - constrained NUMERIC(10, 4)
            //    - unconstrained NUMERIC
            //    - DOUBLE PRECISION
            pgStatement.execute("DROP TABLE IF EXISTS " + pgTableName);
            pgStatement.execute("CREATE TABLE " + pgTableName + " (" +
                    "id INT PRIMARY KEY, " +
                    "val_numeric_constrained NUMERIC(10, 4), " +
                    "val_numeric_unconstrained NUMERIC, " +
                    "val_double DOUBLE PRECISION" +
                    ")");

            // 2. Insert test data with non-zero decimal digits
            try (PreparedStatement insertStmt = pgConnection.prepareStatement(
                    "INSERT INTO " + pgTableName + " VALUES (?, ?, ?, ?)")) {
                insertStmt.setInt(1, 1);
                insertStmt.setBigDecimal(2, new BigDecimal("123.4567"));
                insertStmt.setBigDecimal(3, new BigDecimal("89.123456789"));
                insertStmt.setDouble(4, 42.9876);
                insertStmt.executeUpdate();
            }

            // 3. Copy the table to H2 using copyResultSetToDatabase
            try (ResultSet resultSet = pgStatement.executeQuery("SELECT * FROM " + pgTableName)) {
                PostGISUtilities.copyResultSetToDatabase(pgConnection, resultSet, connection, h2TableName, true, 5);
            }

            // 4. Assert table and rows exist in H2
            assertTrue(JDBCUtilities.tableExists(connection, h2TableName));
            assertEquals(1, JDBCUtilities.getRowCount(connection, h2TableName));

            // 5. Query H2 and assert that the decimal values were preserved
            try (Statement h2Statement = connection.createStatement();
                 ResultSet rsH2 = h2Statement.executeQuery("SELECT * FROM " + h2TableName + " WHERE id = 1")) {

                assertTrue(rsH2.next(), "Row should exist in target database");

                // (A) Test constrained NUMERIC(10, 4): should equal 123.4567, NOT 123
                BigDecimal constrainedVal = rsH2.getBigDecimal("val_numeric_constrained");
                assertNotNull(constrainedVal);
                assertEquals(0, new BigDecimal("123.4567").compareTo(constrainedVal),
                        "Constrained NUMERIC lost decimal values: " + constrainedVal);

                // (B) Test unconstrained NUMERIC: should preserve decimal fraction (e.g. 89.123456789), NOT round to 89
                double unconstrainedVal = rsH2.getDouble("val_numeric_unconstrained");
                assertEquals(89.123456789, unconstrainedVal, 1e-6,
                        "Unconstrained NUMERIC lost decimal values (rounded to int): " + unconstrainedVal);

                // (C) Test DOUBLE PRECISION
                double doubleVal = rsH2.getDouble("val_double");
                assertEquals(42.9876, doubleVal, 1e-4);
            }

        } finally {
            // Clean up both PostgreSQL and H2 test tables
            try (Connection pgConnection = pgDataSource.getConnection();
                 Statement stmt = pgConnection.createStatement()) {
                stmt.execute("DROP TABLE IF EXISTS " + pgTableName);
            } catch (SQLException ignored) {
            }

            try (Statement h2Stmt = connection.createStatement()) {
                h2Stmt.execute("DROP TABLE IF EXISTS " + h2TableName);
            } catch (SQLException ignored) {
            }
        }
    }


    @Test
    @Order(4)
    public void testRunRoadByUUEID() throws SQLException {
        assumePostGISAvailable();

       // Create SLURM Configuration
        SlurmConfig config = NoiseModellingHPCServerHttpTest.fetchSlurmConfigFromEnv();

        new Write_HPC_Settings().exec(connection,
                Map.of("configuration_name", "local",
                        "host" , config.host,
                        "port", config.port,
                        "user", config.user,
                        "key", config.sshKeyArmoredString
                        ), new EmptyProgressVisitor());

        new ComputePerUUEID().exec(connection,
                Map.of("projectionName", "hexa",
                        "uueid_pattern", "RD_FR_00_0781651",
                        "conf", 1,
                        "configuration_name", "local",
                        "slurm_task_count", 1,
                        "key_password", config.sshKeyPassword),
                new EmptyProgressVisitor());

        // Check cbs
        List<String> expectedCbs = Arrays.asList("Lden3539", "Lden4044", "Lden4549", "Lden5054", "Lden5559",
                "Lden6064", "Lden6569", "Lden7074", "LdenGreaterThan68", "LdenGreaterThan75",
                "Lnight3034", "Lnight3539", "Lnight4044", "Lnight4549", "Lnight5054", "Lnight5559", "Lnight6064",
                "Lnight6569", "LnightGreaterThan62", "LnightGreaterThan70");
        try(Connection pgConnection = pgDataSource.getConnection();
            Statement statement = pgConnection.createStatement();
            ResultSet resultSet = statement.executeQuery("SELECT distinct noiselevel FROM cbs_uge_output.cbs_hexa where uueid='RD_FR_00_0781651' order by noiselevel;")) {
            for (String expectedCb : expectedCbs) {
                assertTrue(resultSet.next());
                assertEquals(expectedCb, resultSet.getString("noiselevel"));
            }
            assertFalse(resultSet.next());
        }

        try(Connection pgConnection = pgDataSource.getConnection();
            Statement statement = pgConnection.createStatement();
            ResultSet resultSet = statement.executeQuery("SELECT COUNT(*) CPT FROM cbs_uge_output.facade_expo_hexa where uueid='RD_FR_00_0781651'")) {
            assertTrue(resultSet.next());
            assertNotEquals(0, resultSet.getInt("CPT"));
        }

        try(Connection pgConnection = pgDataSource.getConnection();
            Statement statement = pgConnection.createStatement();
            ResultSet resultSet = statement.executeQuery("SELECT schools, area from cbs_uge_output.expo where pk = 'RD_FR_00_0781651_Lnight5054';")) {
            assertTrue(resultSet.next());
            assertEquals(1, resultSet.getInt("schools"));
            assertTrue(resultSet.getFloat("area") > 0);
        }

        Timestamp firstEndTime;
        try(Connection pgConnection = pgDataSource.getConnection();
            Statement statement = pgConnection.createStatement();
            ResultSet resultSet = statement.executeQuery("SELECT endtime FROM cbs_uge_output.expo WHERE uueid='RD_FR_00_0781651' LIMIT 1")) {
            assertTrue(resultSet.next());
            firstEndTime = resultSet.getTimestamp("endtime");
        }

        // Running the same UUEID again must skip the computation and keep existing results
        new ComputePerUUEID().exec(connection,
                Map.of("projectionName", "hexa",
                        "uueid_pattern", "RD_FR_00_0781651",
                        "conf", 1,
                        "configuration_name", "local",
                        "slurm_task_count", 1,
                        "key_password", config.sshKeyPassword),
                new EmptyProgressVisitor());

        try(Connection pgConnection = pgDataSource.getConnection();
            Statement statement = pgConnection.createStatement();
            ResultSet resultSet = statement.executeQuery("SELECT endtime FROM cbs_uge_output.expo WHERE uueid='RD_FR_00_0781651' LIMIT 1")) {
            assertTrue(resultSet.next());
            assertEquals(firstEndTime, resultSet.getTimestamp("endtime"));
        }

    }


    @Test
    @Order(4)
    public void testRunTrainByUUEID() throws SQLException {
        assumePostGISAvailable();

        new ComputePerUUEID().exec(connection,
                Map.of("projectionName", "hexa",
                        "uueid_pattern", "RL_FR_00_07800432,RL_FR_00_09100496",
                        "conf", 1,
                        "upload_receivers_level", true),
                new RootProgressVisitor(1, true, 5));

        // Check cbs
        List<String> expectedCbs = Arrays.asList("Lden3539", "Lden4044", "Lden4549", "Lden5054", "Lden5559",
                "Lden6064", "Lden6569", "Lden7074", "LdenGreaterThan68", "LdenGreaterThan75", "Lnight3034",
                "Lnight3539", "Lnight4044", "Lnight4549", "Lnight5054", "Lnight5559", "Lnight6064", "Lnight6569",
                "LnightGreaterThan62");

        List<String> actualCbs = new ArrayList<>();
        try (Connection pgConnection = pgDataSource.getConnection();
             Statement statement = pgConnection.createStatement();
             ResultSet resultSet = statement.executeQuery(
                     "SELECT distinct noiselevel FROM cbs_uge_output.cbs_hexa where uueid='RL_FR_00_07800432' order by noiselevel;")) {
            while (resultSet.next()) {
                actualCbs.add(resultSet.getString("noiselevel"));
            }
        }

        assertNoiseLevelsMatch(expectedCbs, actualCbs);

        // Conventional train must use the 73/65 dB Type C thresholds
        try(Connection pgConnection = pgDataSource.getConnection();
            Statement statement = pgConnection.createStatement();
            ResultSet resultSet = statement.executeQuery(
                    "SELECT noiselevel FROM cbs_uge_output.cbs_hexa WHERE uueid='RL_FR_00_09100496' AND cbstype='C' ORDER BY noiselevel;")) {
            List<String> actualConvCbs = new ArrayList<>();
            while (resultSet.next()) {
                actualConvCbs.add(resultSet.getString("noiselevel"));
            }
            assertEquals(Arrays.asList("LdenGreaterThan73", "LnightGreaterThan65"), actualConvCbs);
        }

        try(Connection pgConnection = pgDataSource.getConnection();
            Statement statement = pgConnection.createStatement();
            ResultSet resultSet = statement.executeQuery("SELECT COUNT(*) CPT FROM cbs_uge_output.facade_expo_hexa where uueid='RL_FR_00_07800432'")) {
            assertTrue(resultSet.next());
            assertNotEquals(0, resultSet.getInt("CPT"));
        }

        // Health exposure bands start at 55 dB Lden and 50 dB Lnight
        try(Connection pgConnection = pgDataSource.getConnection();
            Statement statement = pgConnection.createStatement();
            ResultSet resultSet = statement.executeQuery("SELECT COUNT(*) CPT FROM cbs_uge_output.expo where pk = 'RL_FR_00_07800432_Lnight4044';")) {
            assertTrue(resultSet.next());
            assertEquals(0, resultSet.getInt("CPT"));
        }
    }

    @Test
    @Order(5)
    public void testRunDepartment() throws SQLException {
        assumePostGISAvailable();
        // Create SLURM Configuration
        SlurmConfig config = NoiseModellingHPCServerHttpTest.fetchSlurmConfigFromEnv();

        new Write_HPC_Settings().exec(connection,
                Map.of("configuration_name", "local",
                        "host" , config.host,
                        "port", config.port,
                        "user", config.user,
                        "key", config.sshKeyArmoredString
                ), new EmptyProgressVisitor());

        // Drop previous tables if exists
        try(Connection pgConnection = pgDataSource.getConnection();
            Statement statement = pgConnection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS cbs_uge_output.facade_expo_dept_hexa CASCADE");
            statement.execute("DROP TABLE IF EXISTS cbs_uge_output.expo_dept CASCADE");
            statement.execute("DROP TABLE IF EXISTS cbs_uge_output.cbs_dept_hexa CASCADE");
        }


        new ComputePerDepartment().exec(connection,
                Map.of("projectionName", "hexa",
                        "department", "78",
                        "conf", 1,
                        "configuration_name", "local",
                        "slurm_task_count", 2,
                        "key_password", config.sshKeyPassword,
                        "computation_sources", "Roads and Rails"),
                new EmptyProgressVisitor());

        // Check cbs
        List<String> expectedCbs = Arrays.asList("Lden3539", "Lden4044", "Lden4549", "Lden5054", "Lden5559",
                "Lden6064", "Lden6569", "Lden7074", "LdenGreaterThan68", "LdenGreaterThan73", "LdenGreaterThan75",
                "Lnight3034", "Lnight3539", "Lnight4044", "Lnight4549", "Lnight5054", "Lnight5559", "Lnight6064",
                "Lnight6569", "LnightGreaterThan62", "LnightGreaterThan65", "LnightGreaterThan70");
        try(Connection pgConnection = pgDataSource.getConnection();
            Statement statement = pgConnection.createStatement();
            ResultSet resultSet = statement.executeQuery("SELECT distinct noiselevel FROM \"cbs_uge_output\".\"cbs_dept_hexa\" order by noiselevel;")) {
            for (String expectedCb : expectedCbs) {
                assertTrue(resultSet.next());
                assertEquals(expectedCb, resultSet.getString("noiselevel"));
            }
            assertFalse(resultSet.next());
        }

        try(Connection pgConnection = pgDataSource.getConnection();
            Statement statement = pgConnection.createStatement();
            ResultSet resultSet = statement.executeQuery("SELECT COUNT(*) CPT FROM cbs_uge_output.facade_expo_dept_hexa")) {
            assertTrue(resultSet.next());
            assertNotEquals(0, resultSet.getInt("CPT"));
        }

        try(Connection pgConnection = pgDataSource.getConnection();
            Statement statement = pgConnection.createStatement();
            ResultSet resultSet = statement.executeQuery("SELECT COUNT(*) CPT FROM cbs_uge_output.cbs_dept_hexa WHERE insee_dep = '78' AND typesource = 'F' AND cbstype = 'C'")) {
            assertTrue(resultSet.next());
            assertEquals(4, resultSet.getInt("CPT"));
        }

        try(Connection pgConnection = pgDataSource.getConnection();
            Statement statement = pgConnection.createStatement();
            ResultSet resultSet = statement.executeQuery("SELECT schools, area from cbs_uge_output.expo_dept where pk = '78_R_Lnight5054';")) {
            assertTrue(resultSet.next());
            assertEquals(1, resultSet.getInt("schools"));
            assertTrue(resultSet.getFloat("area") > 0);
        }

        // Department noise level should be the same as UUEID noise level (there is a single UUEID for roads in the input data)
        try(Connection pgConnection = pgDataSource.getConnection();
            Statement statement = pgConnection.createStatement();
            ResultSet resultSet = statement.executeQuery("SELECT d.the_geom as the_geom,d.lden dep_lden, u.lden uueid_lden, d.lden - u.lden diff from cbs_uge_output.facade_expo_dept_hexa d, cbs_uge_output.facade_expo_hexa u where ST_Intersects(ST_Expand(d.the_geom, 1, 1) , u.the_geom) and u.uueid='RD_FR_00_0781651' and d.typesource = 'R'")) {
            while(resultSet.next()) {
                assertEquals(0.0, resultSet.getFloat("diff"), 0.01, String.format(
                        "LDEN Department %.2f dB UUEID %.2f dB for geometry: %s",
                        resultSet.getFloat("dep_lden"),
                        resultSet.getFloat("uueid_lden"),
                        EWKTUtils.ewkb2ewkt(JTSUtils.geometry2ewkb((Geometry) resultSet.getObject("the_geom")))
                ));
            }
        }

        try(Connection pgConnection = pgDataSource.getConnection();
            Statement statement = pgConnection.createStatement();
            ResultSet resultSet = statement.executeQuery("SELECT d.the_geom as the_geom,d.ln dep_ln, u.ln uueid_ln, d.ln - u.ln diff from cbs_uge_output.facade_expo_dept_hexa d, cbs_uge_output.facade_expo_hexa u where ST_Intersects(ST_Expand(d.the_geom, 1, 1) , u.the_geom) and u.uueid='RD_FR_00_0781651' and d.typesource = 'R'")) {
            while(resultSet.next()) {
                assertEquals(0.0, resultSet.getFloat("diff"), 0.01, String.format("LN Department %.2f dB UUEID %.2f dB for geometry: %s", resultSet.getFloat("dep_ln"), resultSet.getFloat("uueid_ln"), resultSet.getObject("the_geom")));
            }
        }
    }

    /**
     * Deserialize AttenuationOutput object or AttenuationOutput child object.
     * Note: the FAIL_ON_UNKNOWN_PROPERTIES feature ensure that the deserialization won't fail for children of
     * AttenuationOutput with additional attributes.
     *
     * @param json The serialized AttenuationOutput
     * @return Deserialized AttenuationOutput object
     * @throws JsonProcessingException if the deserialization fails
     */
    public static CnossosAttenuationOutput jsonToAttenuationOutput(String json) throws JsonProcessingException {
        ObjectMapper mapper = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        mapper.addMixIn(Coordinate.class, CoordinateMixin.class);
        mapper.registerModule(new JtsModule());
        return mapper.readValue(json, CnossosAttenuationOutput.class);

    }

    /**
     * Check if there is no issue when there is no data for rails in the area
     * @throws SQLException
     * @throws JsonProcessingException
     */
    @Test
    @Order(4)
    public void testRaysByUUEIDNoRails() throws SQLException, JsonProcessingException {
        assumePostGISAvailable();

        try (Connection pgConnection = pgDataSource.getConnection()) {
            pgConnection.createStatement().execute("ALTER TABLE cbs_uge_output.ferroviaire_troncon_hexa rename to ferroviaire_troncon_hexa_original;");
            pgConnection.createStatement().execute("CREATE TABLE cbs_uge_output.ferroviaire_troncon_hexa AS SELECT * FROM cbs_uge_output.ferroviaire_troncon_hexa_original LIMIT 0;");
            new ComputePerUUEID().exec(connection,
                    Map.of("projectionName", "hexa",
                            "uueid_pattern", "RD_FR_00_0781651",
                            "conf", 1,
                            "receiver_rays", "SRID=2154 ;Point Z (619374.6236716803 6823858.270862409 4)"),
                    new EmptyProgressVisitor());


            List<CnossosAttenuationOutput> attenuationOutputs = new ArrayList<>();
            try(Statement st = connection.createStatement();
                ResultSet rs = st.executeQuery("SELECT IDSOURCE, PATH FROM RAYS ORDER BY POS_SOL, IDRECEIVER, IDSOURCE, PERIOD")) {
                while(rs.next()) {
                    String jsonPath = rs.getString("PATH");
                    CnossosAttenuationOutput attenuationOutput = jsonToAttenuationOutput(jsonPath);
                    attenuationOutputs.add(attenuationOutput);
                }
            }
            assertFalse(attenuationOutputs.isEmpty());
        } finally {
            // restore table
            try (Connection pgConnection = pgDataSource.getConnection()) {
                pgConnection.createStatement().execute("DROP TABLE IF EXISTS cbs_uge_output.ferroviaire_troncon_hexa;");
                pgConnection.createStatement().execute("ALTER TABLE cbs_uge_output.ferroviaire_troncon_hexa_original rename to ferroviaire_troncon_hexa;");
            } catch (Exception ex) {
                logger.error(ex.getLocalizedMessage(), ex);
            }
        }

    }


    @Test
    @Order(4)
    public void testRaysByUUEIDNoRoads() throws SQLException, JsonProcessingException {
        assumePostGISAvailable();

        new Sql(connection).execute("DROP TABLE IF EXISTS RAYS");
        try (Connection pgConnection = pgDataSource.getConnection()) {
            pgConnection.createStatement().execute("ALTER TABLE cbs_uge_output.routier_emission_hexa rename to routier_emission_hexa_original;");
            pgConnection.createStatement().execute("CREATE TABLE cbs_uge_output.routier_emission_hexa AS SELECT * FROM cbs_uge_output.routier_emission_hexa_original LIMIT 0;");
            new ComputePerUUEID().exec(connection,
                    Map.of("projectionName", "hexa",
                            "uueid_pattern", "RL_FR_00_07800432",
                            "conf", 1,
                            "receiver_rays", "SRID=2154 ;Point Z (619374.6236716803 6823858.270862409 4)"),
                    new EmptyProgressVisitor());

            List<CnossosAttenuationOutput> attenuationOutputs = new ArrayList<>();
            try (Statement st = connection.createStatement();
                 ResultSet rs = st.executeQuery("SELECT IDSOURCE, PATH FROM RAYS ORDER BY POS_SOL, IDRECEIVER, IDSOURCE, PERIOD")) {
                while (rs.next()) {
                    String jsonPath = rs.getString("PATH");
                    CnossosAttenuationOutput attenuationOutput = jsonToAttenuationOutput(jsonPath);
                    attenuationOutputs.add(attenuationOutput);
                }
            }
            assertFalse(attenuationOutputs.isEmpty());
        } finally {
            // restore table
            try (Connection pgConnection = pgDataSource.getConnection()) {
                pgConnection.createStatement().execute("DROP TABLE IF EXISTS cbs_uge_output.routier_emission_hexa;");
                pgConnection.createStatement().execute("ALTER TABLE cbs_uge_output.routier_emission_hexa_original rename to routier_emission_hexa;");
            } catch (Exception ex) {
                logger.error(ex.getLocalizedMessage(), ex);
            }
        }
    }

    @Test
    @Order(4)
    public void testRaysByUUEID() throws SQLException, JsonProcessingException {
        assumePostGISAvailable();

        new ComputePerUUEID().exec(connection,
                Map.of("projectionName", "hexa",
                        "uueid_pattern", "RD_FR_00_0781651",
                        "conf", 1,
                        "receiver_rays", "SRID=2154 ;Point Z (619374.6236716803 6823858.270862409 4)"),
                new EmptyProgressVisitor());

        logger.info(ScriptUtilities.formatSqlQueryResult(new Sql(connection), "SELECT POS_SOL, IDRECEIVER, IDSOURCE, PERIOD, LEQ FROM RAYS ORDER BY POS_SOL, IDRECEIVER, IDSOURCE, PERIOD", 120));
        logger.info(ScriptUtilities.formatSqlQueryResult(new Sql(connection), "SELECT * FROM RECEIVERS_LEVEL", 120));
        List<CnossosAttenuationOutput> attenuationOutputs = new ArrayList<>();
        try(Statement st = connection.createStatement();
            ResultSet rs = st.executeQuery("SELECT IDSOURCE, PATH FROM RAYS ORDER BY POS_SOL, IDRECEIVER, IDSOURCE, PERIOD")) {
            while(rs.next()) {
                String jsonPath = rs.getString("PATH");
                CnossosAttenuationOutput attenuationOutput = jsonToAttenuationOutput(jsonPath);
                attenuationOutputs.add(attenuationOutput);
            }
        }
        assertFalse(attenuationOutputs.isEmpty());
    }

    @Test
    @Order(4)
    public void testRaysByDepartment() throws SQLException, JsonProcessingException {
        assumePostGISAvailable();

        new ComputePerDepartment().exec(connection,
                Map.of("projectionName", "hexa",
                        "department", "78",
                        "conf", 1,
                        "receiver_rays", "SRID=2154 ;Point Z (619374.6236716803 6823858.270862409 4)"),
                new EmptyProgressVisitor());

        logger.info(ScriptUtilities.formatSqlQueryResult(new Sql(connection), "SELECT POS_SOL, IDRECEIVER, IDSOURCE, PERIOD, LEQ FROM RAYS ORDER BY POS_SOL, IDRECEIVER, IDSOURCE, PERIOD", 120));
        logger.info(ScriptUtilities.formatSqlQueryResult(new Sql(connection), "SELECT * FROM RECEIVERS_LEVEL", 120));

        List<CnossosAttenuationOutput> attenuationOutputs = new ArrayList<>();
        try(Statement st = connection.createStatement();
            ResultSet rs = st.executeQuery("SELECT IDSOURCE, PATH FROM RAYS ORDER BY POS_SOL, IDRECEIVER, IDSOURCE, PERIOD")) {
            while(rs.next()) {
                String jsonPath = rs.getString("PATH");
                CnossosAttenuationOutput attenuationOutput = jsonToAttenuationOutput(jsonPath);
                attenuationOutputs.add(attenuationOutput);
            }
        }
        assertFalse(attenuationOutputs.isEmpty());
    }

    @Test
    @Order(4)
    public void testExposeDem() throws SQLException {
        new ExposeDEMforUniqueUUEID().exec(connection,
                Map.of("projectionName", "hexa",
                        "uueid", "RD_FR_00_0781651",
                        "conf", 1),
                new EmptyProgressVisitor());

        // Check dem_hexa
        try (Connection pgConnection = pgDataSource.getConnection()) {
            assertTrue(JDBCUtilities.tableExists(pgConnection, "cbs_uge_output.dem_hexa"));
            int rows = JDBCUtilities.getRowCount(pgConnection, "cbs_uge_output.dem_hexa");
            assertTrue(rows > 0, "No contour line was pushed to cbs_uge_output.dem_hexa");
            // All the contour lines belong to the processed uueid and lie on their level
            try (Statement statement = pgConnection.createStatement();
                 ResultSet resultSet = statement.executeQuery("SELECT COUNT(*) CPT FROM cbs_uge_output.dem_hexa " +
                         "WHERE uueid = 'RD_FR_00_0781651' " +
                         "AND ABS(ST_ZMin(the_geom) - idiso) < 0.01 AND ABS(ST_ZMax(the_geom) - idiso) < 0.01")) {
                assertTrue(resultSet.next());
                assertEquals(rows, resultSet.getInt("CPT"));
            }
            try (Statement statement = pgConnection.createStatement();
                 ResultSet resultSet = statement.executeQuery("SELECT COUNT(*) CPT FROM cbs_uge_output.dem_hexa " +
                         "WHERE uueid = 'RD_FR_00_0781651' AND pos_sol IS NOT NULL")) {
                assertTrue(resultSet.next());
                assertEquals(rows, resultSet.getInt("CPT"));
            }
            // Contour levels are multiples of the 1 m interval
            try (Statement statement = pgConnection.createStatement();
                 ResultSet resultSet = statement.executeQuery("SELECT COUNT(*) CPT FROM cbs_uge_output.dem_hexa " +
                         "WHERE ABS(idiso - ROUND(idiso)) > 0.01")) {
                assertTrue(resultSet.next());
                assertEquals(0, resultSet.getInt("CPT"));
            }
        }
    }


    @Test
    @Order(2)
    public void testGenerateTrainSources() throws SQLException {
        assumePostGISAvailable();

        new Generate_train_sources().exec(connection, Map.of("projectionName", "hexa"), new EmptyProgressVisitor());

        try (Connection pgConnection = pgDataSource.getConnection()) {
            assertTrue(JDBCUtilities.tableExists(pgConnection, "cbs_uge_output.ferroviaire_emission_hexa"));
            // table must contain rows
            int rowCount = JDBCUtilities.getRowCount(pgConnection, "cbs_uge_output.ferroviaire_emission_hexa");
            assertNotEquals(0, rowCount);
            // Check LGV / conventional platform mapping
            Map<String, String> expectedPlatforms = Map.of(
                    "RL_FR_00_07800432", "SNCF_LGV",
                    "RL_FR_00_09100496", "SNCF");
            for (Map.Entry<String, String> entry : expectedPlatforms.entrySet()) {
                try (Statement statement = pgConnection.createStatement();
                     ResultSet resultSet = statement.executeQuery(
                             "SELECT DISTINCT platform FROM cbs_uge_output.ferroviaire_troncon_hexa WHERE uueid='" + entry.getKey() + "'")) {
                    assertTrue(resultSet.next());
                    assertEquals(entry.getValue(), resultSet.getString("platform"));
                    assertFalse(resultSet.next());
                }
            }
            // Check if all train lines have been converted to line source
            String query = """
                    SELECT t.idtroncon, nt.engmoteur, max(nt.tdiurne) traffic_jour, max(nt.tnuit) traffic_nuit, max(nt.tsoir) traffic_soir
                    FROM cbs_uge_input.n_ferroviaire_trafic nt, cbs_uge_input.n_ferroviaire_troncon_l t LEFT JOIN cbs_uge_input.N_ferroviaire_tunnel tun ON (T.idtroncon = TUN.idtroncon) , cbs_uge_input.n_ferroviaire_vitesse nfv
                    WHERE idtunnel is null and nt.idtroncon = t.idtroncon AND t.idtroncon = nfv.idtroncon AND nt.idtroncon
                    NOT IN (SELECT DISTINCT idtroncon FROM cbs_uge_output.ferroviaire_emission_hexa) GROUP BY t.idtroncon, nt.engmoteur ORDER BY nt.engmoteur, t.idtroncon
                    """;

            List<String> missingTroncon = new ArrayList<>();
            try (Statement statement = pgConnection.createStatement(); ResultSet resultSet = statement.executeQuery(
                    query)) {
                while (resultSet.next()) {
                    missingTroncon.add(new Formatter(Locale.ROOT).format("%s - %s - j:%.2f - n:%.2f - s:%.2f", resultSet.getString("idtroncon"),
                            resultSet.getString("engmoteur"), resultSet.getDouble("traffic_jour"),
                            resultSet.getDouble("traffic_nuit"), resultSet.getDouble("traffic_soir")).toString());
                }
            }
            for (String troncon : missingTroncon) {
                logger.warn("Missing troncon: {}", troncon);
            }
            assertEquals(0, missingTroncon.size());
            // Keep only the most significant (highest leq) sound source for each unique idtroncon
            // to reduce the computation time of the next unit tests
            StringBuilder globalLevel = new StringBuilder();
            for (int frequency : ProfileBuilder.DEFAULT_FREQUENCIES_THIRD_OCTAVE) {
                if (!globalLevel.isEmpty()) {
                    globalLevel.append('+');
                } else {
                    globalLevel.append("10*log(");
                }
                globalLevel.append("power(10,COALESCE(hzd").append(frequency).append(",0)/10)+")
                        .append("power(10,COALESCE(hze").append(frequency).append(",0)/10)+")
                        .append("power(10,COALESCE(hzn").append(frequency).append(",0)/10)");
            }
            globalLevel.append(')');
            try (Statement statement = pgConnection.createStatement()) {
                int deleted = statement.executeUpdate("DELETE FROM cbs_uge_output.ferroviaire_emission_hexa f WHERE f.pk NOT IN (" +
                        "SELECT DISTINCT ON (idtroncon) pk FROM cbs_uge_output.ferroviaire_emission_hexa " +
                        "ORDER BY idtroncon, " + globalLevel + " DESC)");
                logger.info("Deleted {} entries", deleted);
            }
        }
    }

    private static void assertNoiseLevelsMatch(List<String> expected, List<String> actual) {
        List<String> missing = new ArrayList<>(expected);
        missing.removeAll(actual);      // expected entries absent from the DB
        List<String> unexpected = new ArrayList<>(actual);
        unexpected.removeAll(expected); // DB entries not in the expected list

        if (!missing.isEmpty() || !unexpected.isEmpty()) {
            fail(("noiselevel lists differ:%n"
                    + "  missing    (expected but not in DB): %s%n"
                    + "  unexpected (in DB but not expected): %s"
            ).formatted(missing, unexpected));
        }
        // ORDER BY noiselevel is a lexical sort, so the order must match as well
        assertEquals(expected, actual,("noiselevel lists differ in order:%n"
                + "  expected: %s%n"
                + "  actual:   %s").formatted(expected, actual));
    }
}
