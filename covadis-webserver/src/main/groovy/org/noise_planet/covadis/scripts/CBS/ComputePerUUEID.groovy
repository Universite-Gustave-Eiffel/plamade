package org.noise_planet.covadis.scripts.CBS

import com.zaxxer.hikari.HikariDataSource
import groovy.sql.Sql
import groovy.transform.CompileStatic
import groovy.transform.Field
import it.unimi.dsi.fastutil.longs.LongOpenHashSet
import it.unimi.dsi.fastutil.longs.LongSet
import org.h2.value.ValueGeometry
import org.h2gis.api.EmptyProgressVisitor
import org.h2gis.api.ProgressVisitor
import org.h2gis.utilities.GeometryMetaData
import org.h2gis.utilities.GeometryTableUtilities
import org.h2gis.utilities.JDBCUtilities
import org.h2gis.utilities.TableLocation
import org.h2gis.utilities.dbtypes.DBTypes
import org.locationtech.jts.geom.Geometry
import org.locationtech.jts.io.twkb.TWKBWriter
import org.noise_planet.covadis.webserver.database.PostGISUtilities
import org.noise_planet.covadis.webserver.utilities.ScriptUtilities
import org.noise_planet.noisemodelling.jdbc.utils.DataBaseUtilities
import org.noise_planet.noisemodelling.scripts.Acoustic_Tools.Create_Isosurface
import org.noise_planet.noisemodelling.scripts.Database_Manager.Add_Primary_Key
import org.noise_planet.noisemodelling.scripts.Geometric_Tools.Enrich_DEM_with_rail
import org.noise_planet.noisemodelling.scripts.Geometric_Tools.Enrich_DEM_with_road
import org.noise_planet.noisemodelling.scripts.Geometric_Tools.Enrich_Landcover_with_rail
import org.noise_planet.noisemodelling.scripts.NoiseModelling.Noise_level_from_source
import org.noise_planet.noisemodelling.scripts.Receivers.Building_Grid
import org.noise_planet.noisemodelling.scripts.Receivers.Delaunay_Grid
import org.noise_planet.noisemodelling.webserver.database.DatabaseManagement
import org.slf4j.Logger
import org.slf4j.LoggerFactory

import javax.sql.DataSource
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.Statement
import java.time.Instant

title = 'Full NoiseModelling computation that output results for each UUEID separately'
description = 'Full NoiseModelling computation that output results for each UUEID separately'

inputs = [
        projectionName: [
                name         : "Projection name",
                title        : "Projection name",
                description  : "Projection name",
                allowedValues: ["hexa", "guad", "guya", "mart", "reun"],
                type         : String.class
        ],
        uueid_pattern : [
                title      : "UUEID(s)",
                name       : "UUEID(s)",
                description: "UUEID pattern on roads/rails to compute. eg. RD_FR_00_044% <p>A percent sign % - represents zero, one, or multiple characters.</p>" +
                        "<p>A underscore sign _ - represents a single character</p><p>Or a list of UUEID separated by comma</p>",
                type       : String.class
        ],
        conf          : [
                title      : "Configuration identifier",
                name       : "Configuration identifier",
                description: "Configuration identifier defined in cbs_uge_input.nm_conf ",
                type       : Integer.class
        ],
        configuration_name      : [
                name       : 'HPC Configuration Name',
                title      : 'HPC Configuration Name',
                description: 'Slurm SSH access configuration name written through Write_HPC_Settings WPS Script',
                min        : 0, max: 1,
                type       : String.class
        ],
        key_password        : [
                name       : 'SSH Private Key password',
                title      : 'SSH Private Key password',
                description: 'Optional private key password',
                min        : 0, max: 1,
                type       : String.class
        ],
        slurm_task_count            : [
                name       : 'Slurm task count',
                title      : 'Slurm task count',
                description: 'Number of parallel jobs for the computation on the Slurm server.',
                default    : 8,
                type       : Integer.class
        ],
        receiver_rays        : [
                name       : 'Receiver rays profile',
                title      : 'Receiver rays profile',
                description: 'Replace computed receiver by the provided one (WKT) and combine the RAYS table to the main connection',
                min        : 0, max: 1,
                type       : String.class
        ],
        upload_receivers_level: [
                name       : 'Upload receivers levels',
                title      : 'Upload receivers levels',
                description: 'Upload the table cbs_uge_output.RECEIVERS_LEVEL_POS containing the noise levels of all receivers (lot of rows)',
                type       : Boolean.class,
                default    : false
        ],
        use_snapshot: [
                name       : 'Snapshot NoiseModelling container',
                title      : 'Use the snapshot version of NoiseModelling on the slurm HPC instead of the latest release',
                description: 'Use the snapshot version of NoiseModelling on the slurm HPC instead of the latest release. ' +
                        'This option is only used when running the noise propagation on the HPC cluster.',
                default    : false,
                type       : Boolean.class
        ]
]

outputs = [result: [name: 'Result output string', title: 'Result output string', description: 'Result table name. Can be used as input for another WPS process', type: String.class]]

@Field
static final int batchSize = 100

/**
 * Maximum length for local computation, use HPC from this length of sound sources
 */
@Field
static final double lengthMaxLocalComputation = 1000

/**
 * Minimal number of receivers to use HPC
 */
@Field
static final double maximalReceiversToLocalComputation = 100

/**
 * Distance in meters to place receivers near building facades (for population exposures)
 */
@Field
static final double distanceFacadeBuildingsReceivers = 0.1

/**
 * Minimal distance in meters to place receivers near building facades (for iso contours)
 */
@Field
static final double distanceDelaunayBufferFacade = 0.5

/**
 * Noise barriers are split by this distance in order to follow the DEM without issues
 */
@Field
static final double barrier_length = 1.0;


def exec(Connection connection, Map input, ProgressVisitor progress) {
    Logger logger = LoggerFactory.getLogger(this.class)

    // Fetch PostGIS connection settings from the configuration table
    Sql h2sql = new Sql(connection)
    if (!JDBCUtilities.tableExists(connection, "POSTGIS_CONFIGURATION")) {
        throw new RuntimeException("The table POSTGIS_CONFIGURATION does not exist. Please run the Write_PostGIS_Settings process first to create and fill this table with the connection settings to the PostGIS database.")
    }

    def postgisConfig = h2sql.firstRow("SELECT * FROM POSTGIS_CONFIGURATION")

    try (DataSource dataSource = PostGISUtilities.createPostgisDataSource(
            postgisConfig['user_name'] as String,
            postgisConfig['password'] as String,
            postgisConfig['port'].toString(), postgisConfig['database_name'] as String, postgisConfig['host'] as String)
         Connection pgConnection = dataSource.getConnection()) {
        logger.info("Connected to PostgreSQL database")
        pgConnection.setAutoCommit(true)
        Sql sql = new Sql(pgConnection)

        def mainConfiguration = fetchNoiseModellingConfiguration(sql, input.conf as Integer)

        // Fetch nuts table
        Map<String, String> codeDeptToNuts = fetchCodeDeptToNutsMap(sql)


        // Collect the list of UUEID to compute
        List<String> uueids = new ArrayList<>()
        if((input.uueid_pattern as String).contains(",")) {
            (input.uueid_pattern as String).split(",").stream().forEach {
                listUUEID(it.trim() as String, sql, input, uueids)
            }
        } else {
            listUUEID(input.uueid_pattern as String, sql, input, uueids)
        }
        ProgressVisitor stepsProgress = progress.subProcess(uueids.size()) // long running sub tasks

        if (uueids.isEmpty()) {
            throw new IllegalArgumentException("No match for the provided uueid '${input.uueid_pattern}'")
        }

        boolean checkComputed = !Boolean.parseBoolean(input.get("_skip_computed_check")?.toString())
        Set<String> alreadyComputedUUEIDs = null
        if (checkComputed && uueids.size() > 1) {
            alreadyComputedUUEIDs = getAlreadyComputedUUEIDs(pgConnection, input)
        }

        List<String> failedUUEIDs = new ArrayList<>()
        def tempDirectory = File.createTempDir()
        try {
            uueids.each {
                DataSource h2DataSource = null
                try {
                    boolean alreadyComputed = checkComputed && (alreadyComputedUUEIDs != null ?
                            alreadyComputedUUEIDs.contains(it) : isUUEIDAlreadyComputed(pgConnection, it, input))
                    if (alreadyComputed) {
                        logger.info("UUEID {} is already computed, skipping", it)
                        return
                    }
                    // Create a local H2 database for this task
                    h2DataSource = DatabaseManagement.createH2DataSource(tempDirectory.getAbsolutePath() ,
                            "h2_${it}", "sa", "sa", "", true)
                    logger.info("Create database for UUEID: $it in directory: $tempDirectory")
                    copyConfigurationTables(h2DataSource, connection)
                    computeForUUEID(it, h2DataSource, pgConnection, stepsProgress, input, mainConfiguration, codeDeptToNuts)

                    copyRaysTableToMainConnection(h2DataSource, input, connection)
                } catch (Exception ex) {
                    logger.error("Computation failed for UUEID ${it}, skipping to next UUEID", ex)
                    failedUUEIDs.add(it)
                } finally {
                    // Delete the database file
                    try {
                        if(h2DataSource instanceof Closeable) {
                            ((Closeable) h2DataSource).close()
                        }
                    } catch (Exception closeEx) {
                        logger.error("Failed to close H2 database for UUEID ${it}", closeEx)
                    }
                    new File(tempDirectory, "h2_${it}.mv.db").delete()
                }
            }
        } finally {
            tempDirectory.deleteDir()
        }

        if (!failedUUEIDs.isEmpty()) {
            logger.error("Computation completed with ${failedUUEIDs.size()} failed UUEID(s): ${failedUUEIDs.join(', ')}")
        }

        // Return results
        return [result: "OK"]
    }


}

static void listUUEID(String uueid, Sql sql, Map input, ArrayList<String> idList) {
    if (uueid.contains("%") || uueid.contains("_")) {
        sql.rows("SELECT DISTINCT uueid from cbs_uge_output.routier_emission_${input.projectionName} WHERE uueid LIKE '$uueid' UNION SELECT DISTINCT uueid from cbs_uge_input.n_ferroviaire_ligne WHERE uueid LIKE '$uueid'" as String).each {
            row ->
                idList.add(row.uueid as String)
        }
    } else {
        idList.add(uueid)
    }
}

/**
 * Check if the computation outputs for the given UUEID are already stored in PostGIS.
 * The receiver rays mode only exports debug tables to the local H2 database, so it is never skipped.
 * @param pgConnection Connection to the PostGIS database
 * @param uueid Infrastructure identifier
 * @param input Input parameters
 * @return true if all required output tables already contain results for this UUEID
 */
static boolean isUUEIDAlreadyComputed(Connection pgConnection, String uueid, Map input) {
    if (input.containsKey("receiver_rays") && (input.receiver_rays as String).length() > 0) {
        return false
    }
    String projectionName = input.projectionName as String
    List<String> requiredTables = [
            "cbs_uge_output.CBS_${projectionName}",
            "cbs_uge_output.facade_expo_${projectionName}",
            "cbs_uge_output.expo",
            "cbs_uge_output.expo_global"
    ]
    Object uploadReceiversLevel = input.get("upload_receivers_level")
    if (uploadReceiversLevel != null && Boolean.parseBoolean(uploadReceiversLevel.toString())) {
        requiredTables.add("cbs_uge_output.receivers_level_pos")
    }
    for (String tableName : requiredTables) {
        if (!JDBCUtilities.tableExists(pgConnection, tableName)) {
            return false
        }
    }
    // expo and expo_global always contain rows for a fully computed UUEID,
    // unlike facade_expo or CBS which may legitimately be empty when nothing is exposed.
    return tableContainsUUEID(pgConnection, "cbs_uge_output.expo", uueid)
            && tableContainsUUEID(pgConnection, "cbs_uge_output.expo_global", uueid)
}

static boolean tableContainsUUEID(Connection pgConnection, String tableName, String uueid) {
    try (PreparedStatement st = pgConnection.prepareStatement("SELECT 1 FROM ${tableName} WHERE uueid = ? LIMIT 1")) {
        st.setString(1, uueid)
        try (ResultSet rs = st.executeQuery()) {
            return rs.next()
        }
    }
}

/**
 * Return the set of UUEIDs already present in both expo and expo_global.
 * The tables are scanned once instead of issuing several metadata and row queries per UUEID.
 * @param pgConnection Connection to the PostGIS database
 * @param input Input parameters
 * @return Set of computed UUEIDs, or an empty set if required tables are missing or receiver rays mode is used
 */
static Set<String> getAlreadyComputedUUEIDs(Connection pgConnection, Map input) {
    if (input.containsKey("receiver_rays") && (input.receiver_rays as String).length() > 0) {
        return new HashSet<>()
    }
    String projectionName = input.projectionName as String
    List<String> requiredTables = [
            "cbs_uge_output.CBS_${projectionName}",
            "cbs_uge_output.facade_expo_${projectionName}",
            "cbs_uge_output.expo",
            "cbs_uge_output.expo_global"
    ]
    Object uploadReceiversLevel = input.get("upload_receivers_level")
    if (uploadReceiversLevel != null && Boolean.parseBoolean(uploadReceiversLevel.toString())) {
        requiredTables.add("cbs_uge_output.receivers_level_pos")
    }
    for (String tableName : requiredTables) {
        if (!JDBCUtilities.tableExists(pgConnection, tableName)) {
            return new HashSet<>()
        }
    }
    Set<String> computed = queryDistinctUUEIDs(pgConnection, "cbs_uge_output.expo")
    if (computed.isEmpty()) {
        return computed
    }
    computed.retainAll(queryDistinctUUEIDs(pgConnection, "cbs_uge_output.expo_global"))
    return computed
}

static Set<String> queryDistinctUUEIDs(Connection pgConnection, String tableName) {
    Set<String> result = new HashSet<>()
    try (Statement st = pgConnection.createStatement();
         ResultSet rs = st.executeQuery("SELECT DISTINCT uueid FROM ${tableName}")) {
        while (rs.next()) {
            String uueid = rs.getString(1)
            if (uueid != null) {
                result.add(uueid)
            }
        }
    }
    return result
}

static void copyRaysTableToMainConnection(HikariDataSource h2DataSource, Map input, Connection connection) {
// Copy rays table from temporary h2 connection to local h2 table
    try (Connection h2Connection = h2DataSource.getConnection()) {
        if (input.containsKey("receiver_rays") && (input.receiver_rays as String).length() > 0
                && JDBCUtilities.tableExists(h2Connection, "RAYS_MERGED")) {
            // Copy RAYS table
            try (ResultSet rs = h2Connection.createStatement().executeQuery("SELECT * FROM RAYS_MERGED")) {
                PostGISUtilities.copyResultSetToDatabase(h2Connection, rs, connection, "RAYS", true, 500)
            }
            // Copy RECEIVERS_LEVEL_MERGED table
            try (ResultSet rs = h2Connection.createStatement().executeQuery("SELECT * FROM RECEIVERS_LEVEL_MERGED")) {
                PostGISUtilities.copyResultSetToDatabase(h2Connection, rs, connection, "RECEIVERS_LEVEL", true, 500)
            }
        }
    }
}

static Map<String, String> fetchCodeDeptToNutsMap(Sql sql) {
    Logger logger = LoggerFactory.getLogger(this.class)
    logger.info("Fetching NUTS table...")
    Map<String, String> codeDeptToNuts = new HashMap<>()
    sql.rows("SELECT code_dept, code_2021 FROM cbs_uge_input.nm_nuts" as String).each { row ->
        codeDeptToNuts.put(row.code_dept as String, row.code_2021 as String)
    }
    codeDeptToNuts
}

static Map fetchNoiseModellingConfiguration(Sql sql, int configurationId) {
    Logger logger = LoggerFactory.getLogger(this.class)
    def mainConfiguration = sql.firstRow("SELECT * FROM cbs_uge_input.nm_conf WHERE confid = ${configurationId}" as String)
    // Log main configuration entries
    logger.info("Configuration:")
    mainConfiguration.each { entry -> logger.info("$entry.key : $entry.value")
    }
    mainConfiguration
}

static void copyConfigurationTables(HikariDataSource h2DataSource, Connection sourceConnection) {
    // Copy the two configuration tables
    try (Connection h2Connection = h2DataSource.getConnection()) {
        try (Statement st = sourceConnection.createStatement(); ResultSet rs =
                st.executeQuery("SELECT * FROM POSTGIS_CONFIGURATION")) {
            PostGISUtilities
                    .copyResultSetToDatabase(sourceConnection, rs, h2Connection, "POSTGIS_CONFIGURATION", true, batchSize)
        }
        if(JDBCUtilities.tableExists(sourceConnection, "SLURM_CONFIGURATION")) {
            try (Statement st = sourceConnection.createStatement(); ResultSet rs =
                    st.executeQuery("SELECT * FROM SLURM_CONFIGURATION")) {
                PostGISUtilities
                        .copyResultSetToDatabase(sourceConnection, rs, h2Connection, "SLURM_CONFIGURATION", true, batchSize)
            }
        }
    }
}

def computeForUUEID(String uueid, DataSource h2DataSource, Connection pgConnection, ProgressVisitor progress, Map input, Map mainConfiguration, Map<String, String> codeDeptToNuts) {
    Instant computationStart = Instant.now()
    ProgressVisitor stepsProgress = progress.subProcess(3) // long running sub tasks

    def pgSql = new Sql(pgConnection)
    Logger logger = LoggerFactory.getLogger(this.class)
    logger.info("Computing for UUEID: $uueid")
    String extractionEnvelopeGeometryWKT

    try(Connection h2Connection = h2DataSource.getConnection()) {
        // Compute envelope of the simulation
        def extractionEnvelopeGeometry = getUueidExtractionEnvelope(pgSql, input, uueid, mainConfiguration)
        extractionEnvelopeGeometryWKT = ValueGeometry.getFromGeometry(extractionEnvelopeGeometry).string

        logger.info("SRID: {}", (extractionEnvelopeGeometry).getSRID())

        fetchDem(input, extractionEnvelopeGeometryWKT, h2Connection, pgConnection, stepsProgress)

        fetchBuildings(
                input,
                pgConnection,
                extractionEnvelopeGeometryWKT, h2Connection, stepsProgress, mainConfiguration.wall_alpha as Double)

        generateReceivers(extractionEnvelopeGeometry, h2Connection,
                mainConfiguration.confdistbuildingsreceivers as Double, mainConfiguration, stepsProgress,
                distanceFacadeBuildingsReceivers, distanceDelaunayBufferFacade, pgConnection, input.projectionName as String)

        processLandCover(input, pgConnection, extractionEnvelopeGeometryWKT, h2Connection)

    }

    def posSols = getUueidPosSols(pgSql, input, uueid)
    ProgressVisitor solProgress = stepsProgress.subProcess(posSols.size())
    new ArrayList<>(posSols).forEach {posSol ->
        logger.info("Compute for pos_sol = $posSol")
        boolean doCompute
        try(Connection h2Connection = h2DataSource.getConnection()) {
            if(isRoadUUEID(uueid)) {
                fetchTrafficSources(input, pgConnection, uueid, h2Connection, posSol)
            } else {
                fetchTrainSources(input, pgConnection, uueid, h2Connection, posSol)
            }
            if( input.containsKey("receiver_rays") && (input.receiver_rays as String).length() > 0) {
                doCompute = true
                generateDebugReceiver(h2Connection, input)
            } else {
                doCompute = GenerateReceiversFiltered(h2Connection, logger, posSol,
                        mainConfiguration.confmaxsrcdist * 1.2d as Double,
                        distanceFacadeBuildingsReceivers + 0.1)
            }
        }
        // Fetch specific road emission at this special height
        if(doCompute) {
            try(Connection h2Connection = h2DataSource.getConnection()) {
                // Adapt the DEM with our special road/train infrastructure height platforms (overwrite dem points located at our sources lines)
                Sql h2Sql = new Sql(h2Connection)
                def sourcesCentroid
                enrichDemForUueidPosSol(input, h2Connection, pgConnection, solProgress, uueid, posSol)
                sourcesCentroid = h2Sql.firstRow("SELECT ST_Centroid(ST_ACCUM(the_geom)) FROM LW_SOURCES")[0] as Geometry
                fetchAtmosphericPeriodFromStations(input, pgConnection, sourcesCentroid, h2Connection, stepsProgress)
            }
            // Run the simulation with this road height
            runSimulation(input, mainConfiguration, h2DataSource, posSol, solProgress)
            mergeOutputRaysTable(h2DataSource, input, posSol)
        } else {
            logger.info("Skip pos_sol {}", posSol)
            posSols.removeElement(posSol)
        }
    }

    try(Connection h2Connection = h2DataSource.getConnection()) {
        // Merge noise levels for each pos sols

        mergeReceiversLevels(posSols, h2Connection)

        if(!(input.containsKey("receiver_rays") && (input.receiver_rays as String).length() > 0)) {
            // Generate IsoContours

            // Extract metadata
            def codeDept = uueid.split("_")[3].substring(0, 3)
            def nutsCode = codeDeptToNuts.get(codeDept)
            logger.info("Processing CBS codeDept: $codeDept, nutsCode: $nutsCode")

            NoiseSource noiseSource = fetchSourceType(pgConnection, uueid)
            generateCBS(h2Connection, stepsProgress, noiseSource)

            generateBuildingsFacadeExpo(h2Connection)

            // CPI is a department-level indicator only: no total population can be
            // assigned to an infrastructure (UUEID), so computeCpi is disabled here.
            generateExposureStatisticsFromFacadeExpo(h2Connection, 0.0d, 0, noiseSource, false)

            // Upload CBS Table to remote PostGIS database
            uploadCBS(h2Connection, pgConnection, uueid, nutsCode, input.projectionName as String)
            uploadIndicatorsTables(h2Connection, pgConnection, uueid, nutsCode, input.projectionName as String, computationStart, Instant.now())
            // Upload other tables
            uploadOptionalTables(h2Connection, pgConnection, uueid, posSols,
                    input)
        }
    }
}

/**
 * Check if the given UUEID represents a road
 * @param uueid The UUEID to check
 * @return true if the UUEID represents a road, false otherwise
 */
static boolean isRoadUUEID(String uueid) {
    return uueid.toLowerCase().startsWith("rd")
}

static String getUueidSourceTable(Map input, String uueid) {
    String sourceTable = isRoadUUEID(uueid) ? "routier_emission" : "ferroviaire_troncon"
    return "cbs_uge_output.${sourceTable}_${input.projectionName}".toString()
}

static Geometry getUueidExtractionEnvelope(Sql pgSql, Map input, String uueid, Map mainConfiguration) {
    String sourceTable = getUueidSourceTable(input, uueid)
    def result = pgSql.firstRow("""SELECT
        ST_Simplify(ST_Buffer(ST_ConvexHull(ST_Collect(the_geom)), ${
            mainConfiguration.confmaxsrcdist * 1.2 + mainConfiguration.confmaxrefldist}), 25) AS geomenv
        FROM ${sourceTable} WHERE uueid = '$uueid'""" as String)
    if (result?.geomenv == null) {
        throw new IllegalArgumentException("No match for the provided uueid '$uueid'")
    }
    return result.geomenv as Geometry
}

static List<String> getUueidPosSols(Sql pgSql, Map input, String uueid) {
    String sourceTable = isRoadUUEID(uueid) ?
            "cbs_uge_output.routier_emission_${input.projectionName}".toString() :
            "cbs_uge_output.ferroviaire_troncon_${input.projectionName}".toString()
    String filters = isRoadUUEID(uueid) ?
            "(franchisst IS NULL OR franchisst = 'Pont')" :
            "NOT pos_sol LIKE '-%'"
    return pgSql.rows("SELECT DISTINCT pos_sol FROM ${sourceTable} WHERE ${filters} AND uueid = '$uueid'" as String)
            .collect { it.pos_sol as String }
}

static void enrichDemForUueidPosSol(Map input, Connection h2Connection, Connection pgConnection,
                                    ProgressVisitor progress, String uueid, String posSol) {
    if (isRoadUUEID(uueid)) {
        enrichDemWithRoads(input, h2Connection, pgConnection, progress, posSol, "uueid = '$uueid'")
    } else {
        enrichDemWithRails(input, h2Connection, pgConnection, posSol, "uueid = '$uueid'")
    }
}

/**
 * Merge the output rays table with the existing rays table
 * @param h2DataSource Local h2 data source
 * @param input Input parameters
 * @param posSol Infrastructure position filter
 */
static mergeOutputRaysTable(DataSource h2DataSource, Map input, String posSol) {
    Logger logger = LoggerFactory.getLogger(ComputePerUUEID.class)
    if( input.containsKey("receiver_rays") && (input.receiver_rays as String).length() > 0) {
        // Merge rays table
        try(Connection h2Connection = h2DataSource.getConnection()) {
            if (!JDBCUtilities.tableExists(h2Connection, "RAYS_MERGED")) {
                DataBaseUtilities.parseScript("""
                            ALTER TABLE RAYS RENAME TO RAYS_MERGED;
                            ALTER TABLE RAYS_MERGED ADD COLUMN POS_SOL VARCHAR(5);
                            UPDATE RAYS_MERGED SET POS_SOL = '$posSol';
                       """, h2Connection, new EmptyProgressVisitor(), logger)
            } else {
                List<String> fields = JDBCUtilities.getColumnNames(h2Connection, "RAYS")
                // Will use the auto increment for the field PK in order to avoid conflicts
                fields.removeElement("PK")
                String fieldsSelect = fields.collect { "RAYS.$it" }.join(", ")
                fields.add("POS_SOL")
                String fieldsNames = fields.join(", ")
                DataBaseUtilities.parseScript("""
                            INSERT INTO RAYS_MERGED($fieldsNames) SELECT $fieldsSelect, '$posSol' FROM RAYS;
                            """, h2Connection, new EmptyProgressVisitor(), logger)
            }
        }
    }
}
/**
 * Upload the UUEID exposure tables to PostGIS.
 *
 * <p>The per-infrastructure {@code expo_global} table only exposes
 * {@code uueid}, {@code nutscode}, {@code ha} and {@code hsd}. CPI and
 * {@code total_pop} depend on the total population and are reported only at
 * department level (Directive 2002/49/EC, Annex VI).</p>
 *
 * @param h2Connection Local H2 connection
 * @param pgConnection Remote PostGIS connection
 * @param uueid Infrastructure identifier
 * @param nutsCode NUTS code of the department
 * @param projectionName Projection name ex: hexa
 * @param beginTime Start of the computation
 * @param endTime End of the computation
 */
static def uploadIndicatorsTables(Connection h2Connection, Connection pgConnection, String uueid, String nutsCode, String projectionName, Instant beginTime, Instant endTime) {
    Logger logger = LoggerFactory.getLogger(Thread.currentThread().getName())
    boolean tableExists = JDBCUtilities.tableExists(pgConnection, "cbs_uge_output.facade_expo_$projectionName")
    if(tableExists) {
        DataBaseUtilities.parseScript("""
            DELETE FROM cbs_uge_output.facade_expo_$projectionName WHERE uueid = '$uueid';
        """, pgConnection, new EmptyProgressVisitor(), logger)
    }

    try( Statement st = h2Connection.createStatement()
         ResultSet rs = st.executeQuery("""SELECT the_geom, idbat , '$uueid' uueid, lden , ln FROM FACADE_EXPO""")) {
        PostGISUtilities.copyResultSetToDatabase(h2Connection, rs, pgConnection,
                "cbs_uge_output.facade_expo_$projectionName", false, batchSize)
    }

    if(!tableExists) {
        // Create index
        DataBaseUtilities.parseScript("""            
            CREATE INDEX ON cbs_uge_output.facade_expo_$projectionName USING GIST (the_geom);
            CREATE INDEX ON cbs_uge_output.facade_expo_$projectionName (uueid);
            CREATE INDEX ON cbs_uge_output.facade_expo_$projectionName (idbat);
            ALTER TABLE cbs_uge_output.facade_expo_$projectionName OWNER TO cbs_uge_group;
        """, pgConnection, new EmptyProgressVisitor(), logger)

    }

    tableExists = JDBCUtilities.tableExists(pgConnection, "cbs_uge_output.expo")
    if(tableExists) {
        DataBaseUtilities.parseScript("""
            DELETE FROM cbs_uge_output.expo WHERE uueid = '$uueid';
        """, pgConnection, new EmptyProgressVisitor(), logger)
    }
    Sql h2Sql = new Sql(h2Connection)
    h2Sql.query("""
            SELECT CONCAT($uueid, '_', NOISELEVEL) pk, $nutsCode nutscode,
                 $uueid UUEID, NOISELEVEL, ROUND(PEOPLE)::integer PEOPLE,
                 ROUND(DWELLINGS)::integer DWELLINGS, HOSPITALS , SCHOOLS , HA  , HSD , AREA , INDICETYPE,
                  CAST($beginTime AS TIMESTAMP WITH TIME ZONE) begintime,
                  CAST($endTime AS TIMESTAMP WITH TIME ZONE) endtime
                 FROM EXPO""", { ResultSet rs ->
        PostGISUtilities.copyResultSetToDatabase(h2Connection, rs, pgConnection,
                "cbs_uge_output.expo", false, batchSize)
    })
    if(!tableExists) {
        // Create index
        DataBaseUtilities.parseScript("""            
            CREATE INDEX ON cbs_uge_output.expo (uueid);
            CREATE INDEX ON cbs_uge_output.expo (NUTSCODE);
            ALTER TABLE cbs_uge_output.expo ALTER COLUMN pk SET NOT NULL;
            ALTER TABLE cbs_uge_output.expo ADD PRIMARY KEY (pk);
            ALTER TABLE cbs_uge_output.expo OWNER TO cbs_uge_group;
        """, pgConnection, new EmptyProgressVisitor(), logger)
    }


    tableExists = JDBCUtilities.tableExists(pgConnection, "cbs_uge_output.expo_global")
    if(tableExists) {
        DataBaseUtilities.parseScript("""
            DELETE FROM cbs_uge_output.expo_global WHERE uueid = '$uueid';
        """, pgConnection, new EmptyProgressVisitor(), logger)
    }
    // EXPO_GLOBAL is shared with the department pipeline, where CPI and total_pop
    // are required. At infrastructure (UUEID) level, Directive 2002/49/EC Annex VI
    // only reports annoyance and sleep disturbance: keep ha/hsd only.
    try( Statement st = h2Connection.createStatement()
         ResultSet rs = st.executeQuery("""SELECT '$uueid' uueid, '$nutsCode' nutscode, HA, HSD FROM EXPO_GLOBAL""")) {
        PostGISUtilities.copyResultSetToDatabase(h2Connection, rs, pgConnection,
                "cbs_uge_output.expo_global", false, batchSize)
    }
    if(!tableExists) {
        // Create index
        DataBaseUtilities.parseScript("""            
            ALTER TABLE cbs_uge_output.expo_global OWNER TO cbs_uge_group;
            COMMENT ON TABLE cbs_uge_output.expo_global IS 'Global exposure table for each infrastructure';
            COMMENT ON COLUMN cbs_uge_output.expo_global.uueid IS 'Unique Infrastructure Identifier';
            COMMENT ON COLUMN cbs_uge_output.expo_global.nutscode IS 'NUTS Code';
            COMMENT ON COLUMN cbs_uge_output.expo_global.ha IS 'Nombre de personnes affectées par la forte gêne';
            COMMENT ON COLUMN cbs_uge_output.expo_global.hsd IS 'Nombre de personnes affectées par les fortes perturbations du sommeil';
        """, pgConnection, new EmptyProgressVisitor(), logger)
    }

}

static void uploadOptionalTables(Connection h2Connection, Connection pgConnection, String uueid, List<String> posSols,Map input) {

    if(input.containsKey("upload_receivers_level") ? input.upload_receivers_level as Boolean : false) {
        def tableExists = JDBCUtilities.tableExists(pgConnection, "cbs_uge_output.receivers_level_pos")
        for (pos_sol in posSols) {
            String tableName = getReceiversLevelsTableName(pos_sol)
            if (tableExists) {
                runSqlQuery(pgConnection, """
                    DELETE FROM cbs_uge_output.receivers_level_pos where uueid = '$uueid' and pos_sol='$pos_sol';
                """)
            }
            try (Statement st = h2Connection.createStatement()
                 ResultSet rs = st.executeQuery("""SELECT '$uueid' uueid, '$pos_sol' pos_sol, * FROM $tableName""")) {
                PostGISUtilities.copyResultSetToDatabase(h2Connection, rs, pgConnection,
                        "cbs_uge_output.receivers_level_pos", false, batchSize)
            }
        }
        if(!tableExists) {
            // Create index
            runSqlQuery(pgConnection, """            
            ALTER TABLE cbs_uge_output.RECEIVERS_LEVEL_POS OWNER TO cbs_uge_group;
            CREATE INDEX ON cbs_uge_output.RECEIVERS_LEVEL_POS USING GIST(THE_GEOM);
            CREATE INDEX ON cbs_uge_output.RECEIVERS_LEVEL_POS (uueid);            
        """)
        }
    }
}

/**
 * Generates H2 SQL to populate the noise range tables.
 * @param ldStart Start value for Lden Type A (e.g., 55)
 * @param lnStart Start value for Lnight Type A (e.g., 50)
 * @param step The dB increment (e.g., 5)
 * @param ldMax The threshold for "GreaterThan" for Lden (e.g., 75)
 * @param lnMax The threshold for "GreaterThan" for Lnight (e.g., 70)
 * @param ldTypeC Start value for Type C Lden (e.g., 68)
 * @param lnTypeC Start value for Type C Lnight (e.g., 62)
 */
static def generateNoiseRangesSql(ldStart, lnStart, step,
                           ldMax, lnMax,
                           ldTypeC, lnTypeC) {

    StringBuilder sql = new StringBuilder()
    double midOffset = step / 2.0

    sql.append("""-- Create range tables
DROP TABLE IF EXISTS ROAD_NOISE_LEVEL_RANGES;
CREATE TABLE ROAD_NOISE_LEVEL_RANGES(cbstype varchar, period varchar, noiselevel_start numeric(5,2), noiselevel_end numeric(5,2), noiselevel_mid numeric(5,2), noiselevel varchar);
""")

    // Format labels like 'Lden5559'
    def makeLabel = { prefix, start, end ->
        return "${prefix}${start.toInteger()}${(end - 1).toInteger()}"
    }

    // Generate INSERT statements
    def addRow = { cbstype, period, start, end, mid, label ->
        sql.append(String.format(Locale.ROOT,
                "INSERT INTO ROAD_NOISE_LEVEL_RANGES (cbstype, period, noiselevel_start, noiselevel_end, noiselevel_mid, noiselevel) VALUES ('%s', '%s', %.2f, %.2f, %.2f, '%s');\n",
                cbstype, period, start, end, mid, label))
    }

    // --- Type A: LDEN ---
    sql.append("-- LDEN Period - Type A\n")
    for (double s = ldStart; s < ldMax; s += step) {
        double e = s + step
        addRow('A', 'LD', s, e, s + midOffset, makeLabel('Lden', s, e))
    }
    // Using step/2 for the GreaterThan midpoint
    addRow('A', 'LD', ldMax, 200.0, ldMax + midOffset, "LdenGreaterThan${ldMax.toInteger()}")

    // --- Type C: LDEN ---
    sql.append("\n-- LDEN Period - Type C\n")
    addRow('C', 'LD', ldTypeC, 200.0, ldTypeC + midOffset, "LdenGreaterThan${ldTypeC.toInteger()}")

    // --- Type A: LNIGHT ---
    sql.append("\n-- LN Period - Type A\n")
    for (double s = lnStart; s < lnMax; s += step) {
        double e = s + step
        addRow('A', 'LN', s, e, s + midOffset, makeLabel('Lnight', s, e))
    }
    // Using step/2 for the GreaterThan midpoint
    addRow('A', 'LN', lnMax, 200.0, lnMax + midOffset, "LnightGreaterThan${lnMax.toInteger()}")

    // --- Type C: LNIGHT ---
    sql.append("\n-- LN Period - Type C\n")
    addRow('C', 'LN', lnTypeC, 200.0, lnTypeC + midOffset, "LnightGreaterThan${lnTypeC.toInteger()}")

    return sql.toString()
}

/**
 * Generates exposure statistics from facade exposure data.
 *
 * <p>Health exposure bands start at 55 dB Lden and 50 dB Lnight, the reporting
 * thresholds of Directive 2002/49/EC, Annex VI.</p>
 *
 * @param h2Connection H2 database connection
 * @param cpiPerPersonPerYear Incidence proportion of ischemic heart disease per person per year
 * @param population Population count
 */
static def generateExposureStatisticsFromFacadeExpo(Connection h2Connection, double cpiPerPersonPerYear, int population,
                                                     NoiseSource source = NoiseSource.ROAD, boolean computeCpi = true) {
    // First compute statistics using 1dB step
    generateExposureStatisticsByStep(h2Connection, 1.0, cpiPerPersonPerYear, population, source, computeCpi)

    // Create the expected ranges (5dB step) for the original EXPO

    def rangeSql = generateNoiseRangesSql(
            55.0,
            50.0,
            5,
            75.0,
            70.0,
            68.0,
            62.0
    )

    runSqlQuery(h2Connection, """
        -- Create range tables
        ${rangeSql}

        DROP TABLE IF EXISTS EXPO;
        CREATE TABLE EXPO(noiselevel varchar, people double,
         dwellings double, hospitals int, schools int, ha float, hsd float, area float, indicetype varchar, noiselevel_start numeric(5,2), noiselevel_end numeric(5,2), noiselevel_mid numeric(5,2));
        -- Fill with default values
        INSERT INTO EXPO
         SELECT noiselevel, 0, 0, 0, 0, 0.0, 0.0, 0.0, 
             period, noiselevel_start, noiselevel_end, noiselevel_mid
         FROM ROAD_NOISE_LEVEL_RANGES WHERE cbstype = 'A';
        -- Sum the values from EXPOSURE_RANGES
        UPDATE EXPO E5DB SET
        dwellings = dwellings
             + (SELECT SUM(E1DB.dwellings) FROM EXPOSURE_RANGES E1DB WHERE E1DB.noiselevel_mid >= E5DB.noiselevel_start AND E1DB.noiselevel_mid < E5DB.noiselevel_end AND E1DB.indicetype=E5DB.indicetype),
        hospitals = hospitals
             + (SELECT SUM(E1DB.hospitals) FROM EXPOSURE_RANGES E1DB WHERE E1DB.noiselevel_mid >= E5DB.noiselevel_start AND E1DB.noiselevel_mid < E5DB.noiselevel_end AND E1DB.indicetype=E5DB.indicetype),
        schools = schools
             + (SELECT SUM(E1DB.schools) FROM EXPOSURE_RANGES E1DB WHERE E1DB.noiselevel_mid >= E5DB.noiselevel_start AND E1DB.noiselevel_mid < E5DB.noiselevel_end AND E1DB.indicetype=E5DB.indicetype),
        people = people
             + (SELECT SUM(E1DB.people) FROM EXPOSURE_RANGES E1DB WHERE E1DB.noiselevel_mid >= E5DB.noiselevel_start AND E1DB.noiselevel_mid < E5DB.noiselevel_end AND E1DB.indicetype=E5DB.indicetype),
        HA = HA
             + (SELECT SUM(E1DB.HA) FROM EXPOSURE_RANGES E1DB WHERE E1DB.noiselevel_mid >= E5DB.noiselevel_start AND E1DB.noiselevel_mid < E5DB.noiselevel_end AND E1DB.indicetype=E5DB.indicetype),
        HSD = HSD
             + (SELECT SUM(E1DB.HSD) FROM EXPOSURE_RANGES E1DB WHERE E1DB.noiselevel_mid >= E5DB.noiselevel_start AND E1DB.noiselevel_mid < E5DB.noiselevel_end AND E1DB.indicetype=E5DB.indicetype);
        -- Update Area using the ISOPHONES table     
        UPDATE EXPO EXPO SET area = area 
             + COALESCE((SELECT AREA FROM ISOPHONES I WHERE cbstype = 'A' AND EXPO.indicetype = I.PERIOD AND EXPO.NOISELEVEL = I.NOISELEVEL), 0);
    """)

    Logger logger = LoggerFactory.getLogger(this.class)
    logger.info(ScriptUtilities.formatSqlQueryResult(new Sql(h2Connection), """SELECT * FROM EXPO""" as String, 120))
}

/**
 * Generates exposure statistics by step.
 *
 * <p>Exposure classes start at 55 dB Lden and 50 dB Lnight
 * (Directive 2002/49/EC, Annex VI).</p>
 *
 * @param h2Connection Database connection
 * @param step Step size (in the aggregation in dB for the computation of population exposures)
 * @param cpiPerPersonPerYear Incidence proportion of ischemic heart disease per person per year
 * @param population Population
 * @return
 */
static def generateExposureStatisticsByStep(Connection h2Connection, double step, double cpiPerPersonPerYear, int population,
                                            NoiseSource source = NoiseSource.ROAD, boolean computeCpi = true) {

    def rangeSql = generateNoiseRangesSql(
            55.0,
            50.0,
            step,
            75.0,
            70.0,
            68.0,
            62.0
    )

    runSqlQuery(h2Connection, """

        -- Compute the rank for each point among others of the same building
        ALTER TABLE FACADE_EXPO ADD COLUMN rank_lden DOUBLE;
        ALTER TABLE FACADE_EXPO ADD COLUMN rank_ln DOUBLE;
        MERGE INTO FACADE_EXPO AS t
        USING (
          SELECT _ROWID_ AS rid,
                 -- Formula: (Row_Number - 1) / (Total_Rows - 1)
                 -- NULLIF protects against Division by Zero if a building has only 1 point
                 CAST(ROW_NUMBER() OVER (PARTITION BY pkbat ORDER BY lden DESC, _ROWID_) - 1 AS DOUBLE) / 
                   NULLIF(COUNT(*) OVER (PARTITION BY pkbat) - 1, 0) AS calculated_lden,
                 
                 CAST(ROW_NUMBER() OVER (PARTITION BY pkbat ORDER BY ln DESC, _ROWID_) - 1 AS DOUBLE) / 
                   NULLIF(COUNT(*) OVER (PARTITION BY pkbat) - 1, 0) AS calculated_ln
          FROM FACADE_EXPO
        ) AS s
        ON t._ROWID_ = s.rid
        WHEN MATCHED THEN
          UPDATE SET t.rank_lden = COALESCE(s.calculated_lden, 0.0),
                     t.rank_ln = COALESCE(s.calculated_ln, 0.0);
        CREATE INDEX ON FACADE_EXPO(pkbat, rank_lden);
        CREATE INDEX ON FACADE_EXPO(pkbat, rank_ln);
        -- compute max level per residential individual building
        DROP TABLE IF EXISTS FACADE_EXPO_MAX_LEVEL;
        CREATE TABLE FACADE_EXPO_MAX_LEVEL AS 
            SELECT B.IDBAT, COALESCE(B.POP, 0) POP, MAX(LDEN) LDEN, MAX(LN) LN  
            FROM FACADE_EXPO F INNER JOIN BUILDINGS B ON ( F.pkbat = B.pk )
            WHERE B.erps_nature IS NULL and B.nb_logts_c = 1 GROUP BY B.IDBAT, B.POP;
        -- compute max level per ERP building
        DROP TABLE IF EXISTS FACADE_EXPO_ERP_MAX_LEVEL;
        CREATE TABLE FACADE_EXPO_ERP_MAX_LEVEL AS
            SELECT COALESCE(B.iderps, B.IDBAT) IDERPS, B.IDBAT, B.erps_nature, MAX(LDEN) LDEN, MAX(LN) LN
            FROM FACADE_EXPO F INNER JOIN BUILDINGS B ON ( F.pkbat = B.pk )
            WHERE B.erps_nature IS NOT NULL
            GROUP BY COALESCE(B.iderps, B.IDBAT), B.IDBAT, B.erps_nature;
        -- Create range tables
        ${rangeSql}

        -- Create main exposure table to upload
        DROP TABLE IF EXISTS EXPOSURE_RANGES;
        CREATE TABLE EXPOSURE_RANGES(noiselevel varchar, people double,
         dwellings double, hospitals int, schools int,rr float, ha float, hsd float, area float, indicetype varchar, noiselevel_start numeric(5,2), noiselevel_end numeric(5,2), noiselevel_mid numeric(5,2));
        -- Fill with default values
        INSERT INTO EXPOSURE_RANGES
         SELECT noiselevel, 0, 0, 0, 0, 0, 0, 0, 0.0,
             period, noiselevel_start, noiselevel_end, noiselevel_mid
         FROM ROAD_NOISE_LEVEL_RANGES WHERE cbstype = 'A';
        -- Update individual residential dwellings and people from FACADE_EXPO_MAX_LEVEL table
        UPDATE EXPOSURE_RANGES SET dwellings = dwellings
             + (SELECT COUNT(*) FROM FACADE_EXPO_MAX_LEVEL FL WHERE 
                 ((indicetype = 'LD' AND FL.LDEN >= noiselevel_start AND FL.LDEN < noiselevel_end) OR
                 (indicetype = 'LN' AND FL.LN >= noiselevel_start AND FL.LN < noiselevel_end)) AND POP > 0),
                 hospitals = hospitals
             + (SELECT COUNT(DISTINCT FL.IDERPS) FROM FACADE_EXPO_ERP_MAX_LEVEL FL WHERE 
                 ((indicetype = 'LD' AND FL.LDEN >= noiselevel_start AND FL.LDEN < noiselevel_end) OR
                 (indicetype = 'LN' AND FL.LN >= noiselevel_start AND FL.LN < noiselevel_end)) AND erps_nature = 'santé et social'),
                 schools = schools
             + (SELECT COUNT(DISTINCT FL.IDERPS) FROM FACADE_EXPO_ERP_MAX_LEVEL FL WHERE 
                 ((indicetype = 'LD' AND FL.LDEN >= noiselevel_start AND FL.LDEN < noiselevel_end) OR
                 (indicetype = 'LN' AND FL.LN >= noiselevel_start AND FL.LN < noiselevel_end)) AND erps_nature = 'Enseignement'),
                 people = people
             + (SELECT COALESCE(SUM(pop), 0) FROM FACADE_EXPO_MAX_LEVEL FL WHERE 
                 ((indicetype = 'LD' AND FL.LDEN >= noiselevel_start AND FL.LDEN < noiselevel_end) OR
                 (indicetype = 'LN' AND FL.LN >= noiselevel_start AND FL.LN < noiselevel_end)));
        -- Update collective dwellings people using the lden and ln rank (keeping 50% of most exposed receivers)        
        UPDATE EXPOSURE_RANGES SET people = people 
             + COALESCE((SELECT sum(b.POP::float/(select count(*) from FACADE_EXPO AFE where AFE.rank_lden < 0.5 and AFE.pkbat=FE.pkbat)) popshare
              FROM FACADE_EXPO FE INNER JOIN BUILDINGS B ON (FE.pkbat = B.pk) 
              WHERE B.erps_nature IS NULL and NB_LOGTS_C > 1 and pop > 0 and FE.rank_lden < 0.5 and
               indicetype = 'LD' AND FE.LDEN >= noiselevel_start AND FE.LDEN < noiselevel_end), 0);
        UPDATE EXPOSURE_RANGES SET people = people 
             + COALESCE((SELECT sum(b.POP::float/(select count(*) from FACADE_EXPO AFE where AFE.rank_ln < 0.5 and AFE.pkbat=FE.pkbat)) popshare
              FROM FACADE_EXPO FE INNER JOIN BUILDINGS B ON (FE.pkbat = B.pk) 
              WHERE B.erps_nature IS NULL and NB_LOGTS_C > 1 and pop > 0 and FE.rank_ln < 0.5 and
               indicetype = 'LN' AND FE.LN >= noiselevel_start AND FE.LN < noiselevel_end), 0);
        -- Update collective dwellings appartments using the lden and ln rank (keeping 50% of most exposed receivers)        
        UPDATE EXPOSURE_RANGES SET dwellings = dwellings 
             + COALESCE((SELECT sum(b.NB_LOGTS_C::float/(select count(*) from FACADE_EXPO AFE where AFE.rank_lden < 0.5 and AFE.pkbat=FE.pkbat)) popshare
              FROM FACADE_EXPO FE INNER JOIN BUILDINGS B ON (FE.pkbat = B.pk) 
              WHERE B.erps_nature IS NULL and NB_LOGTS_C > 1 and pop > 0 and FE.rank_lden < 0.5 and
               indicetype = 'LD' AND FE.LDEN >= noiselevel_start AND FE.LDEN < noiselevel_end), 0);
        UPDATE EXPOSURE_RANGES SET dwellings = dwellings 
             + COALESCE((SELECT sum(b.NB_LOGTS_C::float/(select count(*) from FACADE_EXPO AFE where AFE.rank_ln < 0.5 and AFE.pkbat=FE.pkbat)) popshare
              FROM FACADE_EXPO FE INNER JOIN BUILDINGS B ON (FE.pkbat = B.pk) 
              WHERE B.erps_nature IS NULL and NB_LOGTS_C > 1 and pop > 0 and FE.rank_ln < 0.5 and
               indicetype = 'LN' AND FE.LN >= noiselevel_start AND FE.LN < noiselevel_end), 0);
        """)

    generateHealthStatistics(h2Connection, cpiPerPersonPerYear, population, source, computeCpi)
}

/**
 * Generates health statistics based on exposure data.
 * @param h2Connection Database connection
 * @param cpiPerPersonPerYear Incidence proportion of ischemic heart disease per person per year
 * @param population
 * @return
 */
static def generateHealthStatistics(Connection h2Connection, double cpiPerPersonPerYear, int population,
                                    NoiseSource source = NoiseSource.ROAD, boolean computeCpi = true) {
    boolean isRoad = source == NoiseSource.ROAD
    boolean doCpi = computeCpi && isRoad
    String haFormula = isRoad ?
            "78.9270 - 3.1162 * noiselevel_mid + 0.0342 * noiselevel_mid * noiselevel_mid" :
            "38.1596 - 2.05538 * noiselevel_mid + 0.0285 * noiselevel_mid * noiselevel_mid"
    String hsdFormula = isRoad ?
            "19.4312 - 0.9336 * noiselevel_mid + 0.0126 * noiselevel_mid * noiselevel_mid" :
            "67.5406 - 3.1852 * noiselevel_mid + 0.0391 * noiselevel_mid * noiselevel_mid"
    String cpiExpression = doCpi ? """
            (
                (SUM(CAST(CASE WHEN indicetype = 'LD' AND RR > 1 THEN people * (RR - 1) ELSE 0 END AS DOUBLE)) * $population)
                /
                (SUM(CAST(CASE WHEN indicetype = 'LD' AND RR > 1 THEN people * (RR - 1) ELSE 0 END AS DOUBLE)) + $population)
            ) * CAST(${cpiPerPersonPerYear} AS DOUBLE)""" : "CAST(NULL AS DOUBLE)"
    String totalPopExpression = computeCpi ? "$population" : "CAST(NULL AS DOUBLE)"

    runSqlQuery(h2Connection, """
        -- Compute RR
        UPDATE EXPOSURE_RANGES EXPO SET RR = CASE WHEN noiselevel_mid >= 53 THEN EXP((LN(1.08)/10)*(noiselevel_mid - 53)) ELSE 1 END WHERE indicetype = 'LD';
        -- Compute HA and HSD
        UPDATE EXPOSURE_RANGES EXPO SET HA = people * ($haFormula) / 100.0 WHERE indicetype = 'LD';
        UPDATE EXPOSURE_RANGES EXPO SET HSD = people * ($hsdFormula) / 100.0 WHERE indicetype = 'LN';
        -- Create global indicators
        DROP TABLE IF EXISTS EXPO_GLOBAL;
        CREATE TABLE EXPO_GLOBAL(cpi double precision, ha double precision, hsd double precision, total_pop double precision);
        INSERT INTO EXPO_GLOBAL(cpi, ha, hsd, total_pop)
        SELECT 
            $cpiExpression AS cpi,
            SUM(CAST(CASE WHEN indicetype = 'LD' THEN HA ELSE 0 END AS DOUBLE)) AS ha,
            SUM(CAST(CASE WHEN indicetype = 'LN' THEN HSD ELSE 0 END AS DOUBLE)) AS hsd,
            $totalPopExpression AS total_pop
        FROM EXPOSURE_RANGES
        """)
}

static def generateBuildingsFacadeExpo(Connection h2Connection) {
    // RECEIVERS_LEVEL_MERGED
    def receiversLevelTable = "RECEIVERS_LEVEL_MERGED"

    GeometryMetaData metaData =
            GeometryTableUtilities.getMetaData(h2Connection, receiversLevelTable, "THE_GEOM")

    runSqlQuery(h2Connection, """
        DROP TABLE IF EXISTS FACADE_EXPO;
        CREATE TABLE FACADE_EXPO (THE_GEOM ${metaData.getSQL()}, idbat varchar(32), pkbat int, uueid varchar, lden numeric(5,2), ln numeric(5,2));
        -- Use the offset captured before keepOnlyReceiversInDepartment.
        -- MAX(PK) FROM RECEIVERS_DELAUNAY may have decreased, which would misalign
        -- building receivers with their RECEIVERS_BUILDINGS rows.
        SET @LASTDELAUNAY=(SELECT last_delaunay FROM RECEIVERS_OFFSET);
        -- Receivers from delaunay triangulation and on buildings are merged, we used the last delaunay
        -- primary key to find the appropriate index from the RECEIVERS_BUILDINGS table
        -- Generate exposition per receiver on each building
        INSERT INTO FACADE_EXPO (THE_GEOM, idbat, pkbat, lden, ln)        
        SELECT 
            RL.THE_GEOM, 
            B.IDBAT,
            B.pk pkbat, 
            RL.LDEN,
            RL.LN
        FROM PUBLIC.RECEIVERS R
        INNER JOIN PUBLIC.RECEIVERS_BUILDINGS RB ON (R.PK - @LASTDELAUNAY) = RB.PK
        INNER JOIN PUBLIC.BUILDINGS B ON RB.BUILD_PK = B.PK
        INNER JOIN (
            SELECT 
                IDRECEIVER,
                MAX(CASE WHEN PERIOD = 'DEN' THEN THE_GEOM END) AS THE_GEOM,
                MAX(CASE WHEN PERIOD = 'DEN' THEN LAEQ END) AS LDEN,
                MAX(CASE WHEN PERIOD = 'N' THEN LAEQ END) AS LN,
                MAX(LAEQ) as MAX_LAEQ
            FROM PUBLIC.RECEIVERS_LEVEL_MERGED
            GROUP BY IDRECEIVER
        ) RL ON RL.IDRECEIVER = R.PK
        WHERE R.PK > @LASTDELAUNAY
          AND RL.MAX_LAEQ > 0;
        CREATE INDEX ON FACADE_EXPO (pkbat);
        CREATE INDEX ON FACADE_EXPO(lden);
        CREATE INDEX ON FACADE_EXPO(ln);
    """)
}

@CompileStatic
static def uploadCBS(Connection h2Connection, Connection pgConnection, String uueid, String nutsCode, String projectionName) {
    Sql pgSql = new Sql(pgConnection)
    Sql h2Sql = new Sql(h2Connection)
    int batchSize = 100
    Logger logger = LoggerFactory.getLogger(ComputePerUUEID.class)

    // FGBWrite.execute(h2Connection, "/tmp/isophones_${uueid}.fgb", "ISOPHONES", true)

    GeometryMetaData metaData =
            GeometryTableUtilities.getMetaData(h2Connection, "ISOPHONES", "THE_GEOM")

    if (!JDBCUtilities.tableExists(pgConnection, "cbs_uge_output.CBS_$projectionName")) {
        DataBaseUtilities.parseScript("""
            CREATE TABLE cbs_uge_output.CBS_$projectionName (
                the_geom ${metaData.getSQL()},
                cbstype varchar,
                typesource varchar,
                indicetype varchar,
                nutscode varchar,
                pk varchar not null,
                uueid varchar not null,
                noiselevel varchar);
            ALTER TABLE cbs_uge_output.CBS_$projectionName ADD CONSTRAINT cbs_pk_$projectionName PRIMARY KEY (pk);
            CREATE INDEX ON cbs_uge_output.CBS_$projectionName USING GIST (the_geom);
            CREATE INDEX ON cbs_uge_output.CBS_$projectionName (uueid);
            ALTER TABLE cbs_uge_output.CBS_$projectionName OWNER TO cbs_uge_group;
        """, pgConnection, new EmptyProgressVisitor(), logger)
    }

    DataBaseUtilities.parseScript("""
            DELETE FROM cbs_uge_output.CBS_$projectionName WHERE uueid = '$uueid';
        """, pgConnection, new EmptyProgressVisitor(), logger)

    def insertSql = """
        INSERT INTO cbs_uge_output.CBS_$projectionName
        (the_geom, cbstype, typesource, indicetype, nutscode, pk, uueid, noiselevel) 
        VALUES (ST_GeomFromTWKB(?), ?, ?, ?, ?, ?, ?, ?)
    """ as String

    TWKBWriter twkbWriter = new TWKBWriter()
    twkbWriter.setEncodeZ(true)
    twkbWriter.setXYPrecision(2)
    twkbWriter.setZPrecision(2)
    pgSql.withBatch(batchSize, insertSql) {
        h2Sql.eachRow("SELECT the_geom, cbstype, typesource, PERIOD, '${nutsCode}' as nutscode, noiselevel FROM ISOPHONES" as String) { row ->
            // Insert into PostGIS table
            it.addBatch(twkbWriter.write(row.getObject("the_geom") as Geometry),
                    row.getString("cbstype"), row.getString("typesource"),
                    row.getString("PERIOD"), row.getString("nutscode"),
                    uueid+'_'+row.getString("noiselevel"), uueid,
                    row.getString("noiselevel"))
        }
    }


}

/**
 * Generates an H2 CASE statement string for noise labels expected by the final postgres database.
 * @param period 'LD' or 'LN'
 * @param isoClass e.g., "55.0,60.0,65.0,70.0,75.0,200.0"
 */
static def generateIsoCaseStatement(String period, String isoClass) {
    List<Double> levels = isoClass.split(',').collect { it.toDouble() }
    String prefix = (period == 'LD') ? 'Lden' : 'Lnight'

    // Generate the full CASE statement
    StringBuilder sb = new StringBuilder("(CASE ")
    for (int i = 0; i < levels.size() - 1; i++) {
        double start = levels[i]
        double end = levels[i + 1]

        if (i < levels.size() - 2) {
            sb.append("WHEN ISOLABEL = '${start.toInteger()}-${end.toInteger()}' THEN '${prefix}${start.toInteger()}${(end - 1).toInteger()}' ")
        } else {
            sb.append("WHEN ISOLABEL = '${start.toInteger()}+' THEN '${prefix}GreaterThan${start.toInteger()}' ")
        }
    }
    sb.append("END)")
    return sb.toString()
}

/**
 * <p>Precondition: The RECEIVERS_LEVEL_MERGED table must exist when calling this function.</p>
 * @param h2Connection Connection to h2 database
 * @param nutsCode NUTS code
 * @param progress Progress feedback instance
 * @param source Noise source
 */
static def generateCBS(Connection h2Connection, ProgressVisitor progress, NoiseSource source) {
    Logger logger = LoggerFactory.getLogger(ComputePerUUEID.class)
    ProgressVisitor stepsProgress = progress.subProcess(2)

    // Prepare Noise Level Tables
    setupResultTables(h2Connection)

    // Generate the 4 CBS Maps
    DataBaseUtilities.parseScript("DROP TABLE IF EXISTS ISOPHONES;", h2Connection, new EmptyProgressVisitor(), logger)

    // CBS A - Day/Evening/Night
    processIsoContouring(h2Connection, stepsProgress, "RECEIVERS_LEVEL_DEN_MERGED", "35.0,40.0,45.0,50.0,55.0,60.0,65.0,70.0,75.0,200.0", "LD", "A", "ISOLVL > 0", source == NoiseSource.ROAD)

    // CBS A - Night
    processIsoContouring(h2Connection, stepsProgress, "RECEIVERS_LEVEL_NIGHT_MERGED", "30.0,35.0,40.0,45.0,50.0,55.0,60.0,65.0,70.0,200.0", "LN", "A", "ISOLVL > 0", source == NoiseSource.ROAD)

    if(source == NoiseSource.ROAD || source == NoiseSource.HIGH_SPEED_TRAIN) {
        // CBS C - Day/Evening/Night
        processIsoContouring(h2Connection, stepsProgress, "RECEIVERS_LEVEL_DEN_MERGED", "68.0,200.0", "LD", "C", "ISOLVL > 0", source == NoiseSource.ROAD)

        // CBS C - Night
        processIsoContouring(h2Connection, stepsProgress, "RECEIVERS_LEVEL_NIGHT_MERGED", "62.0,200.0", "LN", "C", "ISOLVL > 0", source == NoiseSource.ROAD)
    } else {
        // Conventional train
        // CBS C - Day/Evening/Night
        processIsoContouring(h2Connection, stepsProgress, "RECEIVERS_LEVEL_DEN_MERGED", "73.0,200.0", "LD", "C", "ISOLVL > 0", false)

        // CBS C - Night
        processIsoContouring(h2Connection, stepsProgress, "RECEIVERS_LEVEL_NIGHT_MERGED", "65.0,200.0", "LN", "C", "ISOLVL > 0", false)
    }
}

/**
 * <p>This function creates temporary tables for DEN (Day/Evening/Night) and N (Night) periods
 * by splitting the data from RECEIVERS_LEVEL_MERGED into separate tables with primary keys.</p>
 *
 * @param h2Connection The database connection
 */
static void setupResultTables(Connection h2Connection) {
    Logger logger = LoggerFactory.getLogger(ComputePerUUEID.class)
    def sql = """
        SET @LASTDELAUNAY=(SELECT last_delaunay FROM RECEIVERS_OFFSET);
        DROP TABLE IF EXISTS RECEIVERS_LEVEL_DEN_MERGED, RECEIVERS_LEVEL_NIGHT_MERGED;
        CREATE TABLE RECEIVERS_LEVEL_DEN_MERGED AS SELECT THE_GEOM, IDRECEIVER, LAEQ FROM RECEIVERS_LEVEL_MERGED WHERE PERIOD='DEN' AND IDRECEIVER < @LASTDELAUNAY;
        ALTER TABLE RECEIVERS_LEVEL_DEN_MERGED ALTER COLUMN IDRECEIVER INTEGER NOT NULL;
        ALTER TABLE RECEIVERS_LEVEL_DEN_MERGED ADD PRIMARY KEY (IDRECEIVER);
        CREATE TABLE RECEIVERS_LEVEL_NIGHT_MERGED AS SELECT THE_GEOM, IDRECEIVER, LAEQ FROM RECEIVERS_LEVEL_MERGED WHERE PERIOD='N' AND IDRECEIVER < @LASTDELAUNAY;
        ALTER TABLE RECEIVERS_LEVEL_NIGHT_MERGED ALTER COLUMN IDRECEIVER INTEGER NOT NULL;
        ALTER TABLE RECEIVERS_LEVEL_NIGHT_MERGED ADD PRIMARY KEY (IDRECEIVER);
    """
    DataBaseUtilities.parseScript(sql, h2Connection, new EmptyProgressVisitor(), logger)
}

static def generateIsoClassSql(String fieldName, String rangeStr) {
    // Convert '55.0,60.0...' into a list of Doubles
    List<Double> levels = rangeStr.split(',').collect { it.toDouble() }

    // Helper to format numbers (remove .0 if not needed)
    def fmt = { Double d -> d % 1 == 0 ? d.toInteger().toString() : d.toString() }

    StringBuilder sql = new StringBuilder("CASE ")

    for (int i = 0; i < levels.size(); i++) {
        double current = levels[i]

        if (i == 0) {
            // Case for values lower than the first threshold: e.g. < 55 -> '-55'
            sql.append("WHEN $fieldName < $current THEN '-${fmt(current)}' ")
        }

        // Ranges between thresholds: e.g. >= 55 AND < 60 -> '55-60'
        if (i > 0 && i < levels.size()) {
            double prev = levels[i-1]
            String label

            if (i == levels.size() - 1) {
                label = "${fmt(prev)}+"
                sql.append("ELSE '$label' ")
            } else {
                label = "${fmt(prev)}-${fmt(current)}"
                sql.append("WHEN $fieldName >= $prev AND $fieldName < $current THEN '$label' ")
            }
        }
    }
    sql.append("END")
    return sql.toString()
}

/**
 * Generates an H2 CASE statement mapping ISOLABEL to the matching ISOLVL index produced by Create_Isosurface.
 * @param isoClass e.g., "55.0,60.0,65.0,70.0,75.0,200.0"
 */
static def generateIsoLevelSql(String isoClass, String fieldName = "ISOLABEL") {
    List<Double> levels = isoClass.split(',').collect { it.toDouble() }
    def fmt = { Double d -> d % 1 == 0 ? d.toInteger().toString() : d.toString() }
    StringBuilder sb = new StringBuilder("(CASE ${fieldName} ")
    for (int i = 0; i < levels.size(); i++) {
        String label
        if (i == 0) {
            label = "-${fmt(levels[0])}"
        } else if (i < levels.size() - 1) {
            label = "${fmt(levels[i - 1])}-${fmt(levels[i])}"
        } else {
            label = "${fmt(levels[i - 1])}+"
        }
        sb.append("WHEN '${label}' THEN ${i} ")
    }
    sb.append("ELSE NULL END)")
    return sb.toString()
}

/**
 * Main sub-function to process Isosurfaces and Insert into ISOPHONES
 * @param conn H2 database connection
 * @param progress Progression instance
 */
private static void processIsoContouring(Connection conn, ProgressVisitor progress, String sourceTable, String isoClass, String period, String cbsType, String filter, boolean roads) {
    Logger logger = LoggerFactory.getLogger(ComputePerUUEID.class)
    String noiseLevelExpr = generateIsoCaseStatement(period, isoClass)
    GeometryMetaData metaData =
            GeometryTableUtilities.getMetaData(conn, sourceTable, "THE_GEOM")
    // Initialize ISOPHONES table if not exists
    DataBaseUtilities.parseScript("""CREATE TABLE IF NOT EXISTS ISOPHONES
                (the_geom GEOMETRY(MULTIPOLYGONZ, ${metaData.getSRID()}),
                 PERIOD varchar, NOISELEVEL varchar, AREA float, cbstype varchar, typesource varchar);
                """, conn, new EmptyProgressVisitor(), logger)


    // Execute Isosurface creation for standard receivers
    ScriptUtilities.execScript(new Create_Isosurface(), conn, [
            resultTable: sourceTable,
            smoothCoefficient: 0,
            isoClass: isoClass
    ], progress)

    // For IsoSurface convert in sql the LAEQ value into the expected ISOLABEL that should be produced by Create_Isosurface block
    def caseWhenSql = generateIsoClassSql("MIN(LAEQ)", isoClass)
    def isoLevelSql = generateIsoLevelSql(isoClass, "B.isolabel")

    def typeSource = roads ? 'R' : 'F'
    // Insert results into ISOPHONES
    DataBaseUtilities.parseScript("""
        -- Fetch the minimum level for each buildings
        DROP TABLE IF EXISTS BUILDINGS_MINIMUM_LEVEL;
        CREATE TABLE BUILDINGS_MINIMUM_LEVEL(build_pk int not null primary key, isolabel varchar) AS SELECT build_pk, $caseWhenSql MIN_LAEQ FROM $sourceTable S 
            INNER JOIN TRIANGLES_OVER_BUILDINGS T ON (S.IDRECEIVER = T.PK_1 OR S.IDRECEIVER = T.PK_2 OR 
            S.IDRECEIVER = T.PK_3) GROUP BY build_pk;
        ALTER TABLE CONTOURING_NOISE_MAP ADD COLUMN IF NOT EXISTS UNDER_BUILDING BOOLEAN DEFAULT FALSE;
        -- Merge current isocontour with the triangles under buildings using the isolabel value extracted from the LAEQ of all the receivers of the same building
        INSERT INTO CONTOURING_NOISE_MAP(THE_GEOM, ISOLABEL, ISOLVL, UNDER_BUILDING)
        SELECT T.THE_GEOM, B.isolabel, $isoLevelSql, TRUE
        FROM TRIANGLES_OVER_BUILDINGS T
        INNER JOIN BUILDINGS_MINIMUM_LEVEL B ON B.build_pk = T.build_pk
        WHERE B.isolabel IS NOT NULL;
        -- Insert standard isophones value from contouring noise map
        INSERT INTO ISOPHONES(the_geom, area, period, noiselevel, cbstype, typesource) 
        SELECT ST_Multi(ST_Accum(THE_GEOM)) THE_GEOM, SUM(st_area(the_geom)) / 1e6 area, 
               '$period', $noiseLevelExpr, '$cbsType', '$typeSource'
        FROM CONTOURING_NOISE_MAP 
        WHERE $filter AND ($noiseLevelExpr) IS NOT NULL
        GROUP BY ISOLABEL;
    """, conn, new EmptyProgressVisitor(), logger)
}

static String getReceiversLevelsTableName(String posSol) {
    return """RECEIVERS_LEVELS_${posSol.replace("-", "m")}"""
}

/**
 * Merge levels of all pos_sol into a single result table
 * @param posSols List of pos_sol to merge
 * @param h2Connection h2 database connection
 * @param uueid Infrastructure identifier
 * @param logger Logger instance
 * @param h2Sql h2 SQL instance
 */
static void mergeReceiversLevels(List<String> posSols, Connection h2Connection) {
    if (posSols.isEmpty()) {
        return
    }
    def posSolsToProcess = new ArrayList<String>(posSols)
    def firstPosSol = posSolsToProcess.pop()
    GeometryMetaData metaData =
            GeometryTableUtilities.getMetaData(h2Connection, getReceiversLevelsTableName(firstPosSol), "THE_GEOM")
    def mergeLevelsQuery = """
        DROP TABLE IF EXISTS RECEIVERS_LEVEL_MERGED;
        CREATE TABLE RECEIVERS_LEVEL_MERGED(THE_GEOM ${metaData.getSQL()}, IDRECEIVER INTEGER, PERIOD VARCHAR, LAEQ NUMERIC(5, 2) NOT NULL);
        INSERT INTO RECEIVERS_LEVEL_MERGED SELECT THE_GEOM, IDRECEIVER, PERIOD, LAEQ FROM ${getReceiversLevelsTableName(firstPosSol)};
        CREATE INDEX ON RECEIVERS_LEVEL_MERGED(IDRECEIVER, PERIOD);
    """ as String

    posSolsToProcess.each { posSol ->
        def posSolTable = getReceiversLevelsTableName(posSol)
        // Energetic merge of this pos_sol into the accumulated table, period-aware
        // on (IDRECEIVER, PERIOD): rows present on both sides are summed, rows present
        // only in this pos_sol are inserted. COALESCE guards against NULL injection when
        // a period row is missing from one side.
        mergeLevelsQuery += """
            -- Update existing levels on merged table by using a energetic sum
            UPDATE RECEIVERS_LEVEL_MERGED RL
            SET LAEQ = 10*log10(power(10,RL.LAEQ/10) + power(10, COALESCE((SELECT B.LAEQ FROM $posSolTable B WHERE B.IDRECEIVER = RL.IDRECEIVER AND B.PERIOD = RL.PERIOD), -999.0)/10))
            WHERE EXISTS (SELECT 1 FROM $posSolTable B WHERE B.IDRECEIVER = RL.IDRECEIVER AND B.PERIOD = RL.PERIOD);
            -- Insert missing receivers/period as is
            INSERT INTO RECEIVERS_LEVEL_MERGED
            SELECT THE_GEOM, IDRECEIVER, PERIOD, LAEQ FROM $posSolTable B
            WHERE NOT EXISTS (SELECT 1 FROM RECEIVERS_LEVEL_MERGED RL WHERE RL.IDRECEIVER = B.IDRECEIVER AND RL.PERIOD = B.PERIOD);
        """ as String

    }

    runSqlQuery(h2Connection, mergeLevelsQuery)

}

/**
 * Merge two receivers level tables into RECEIVERS_LEVEL_MERGED with an energetic sum.
 * @param h2Connection Local H2 connection
 * @param tableA First receivers level table
 * @param tableB Second receivers level table
 */
static void mergeReceiversLevelTables(Connection h2Connection, String tableA, String tableB) {
    GeometryMetaData metaData =
            GeometryTableUtilities.getMetaData(h2Connection, tableA, "THE_GEOM")
    runSqlQuery(h2Connection, """
        DROP TABLE IF EXISTS RECEIVERS_LEVEL_MERGED;
        CREATE TABLE RECEIVERS_LEVEL_MERGED(THE_GEOM ${metaData.getSQL()}, IDRECEIVER INTEGER, PERIOD VARCHAR, LAEQ NUMERIC(5, 2) NOT NULL);
        INSERT INTO RECEIVERS_LEVEL_MERGED SELECT THE_GEOM, IDRECEIVER, PERIOD, LAEQ FROM $tableA;
        UPDATE RECEIVERS_LEVEL_MERGED RL
        SET LAEQ = 10*log10(power(10,RL.LAEQ/10) + power(10, COALESCE((SELECT B.LAEQ FROM $tableB B WHERE B.IDRECEIVER = RL.IDRECEIVER AND B.PERIOD = RL.PERIOD), -999.0)/10))
        WHERE EXISTS (SELECT 1 FROM $tableB B WHERE B.IDRECEIVER = RL.IDRECEIVER AND B.PERIOD = RL.PERIOD);
        INSERT INTO RECEIVERS_LEVEL_MERGED SELECT THE_GEOM, IDRECEIVER, PERIOD, LAEQ FROM $tableB B
        WHERE NOT EXISTS (SELECT 1 FROM RECEIVERS_LEVEL_MERGED RL WHERE RL.IDRECEIVER = B.IDRECEIVER AND RL.PERIOD = B.PERIOD);
        CREATE INDEX ON RECEIVERS_LEVEL_MERGED(IDRECEIVER, PERIOD);
    """
            as String)
}

/**
 * Generate Buildings and Delaunay receivers
 * @param input User input data
 * @param pgConnection PostgreSQL database connection
 * @param uueid Infrastructure identifier
 * @param extractionEnvelopeGeometry Extraction envelope geometry
 * @param h2Connection H2 database connection
 * @param deltaBuildingsReceivers Delta for building receivers
 * @param mainConfiguration Main configuration map from config table on PostGIS database
 * @param stepsProgress Progress visitor for tracking steps
 * @param distanceBuildingsReceiverFromFacade Distance in meters to place receivers associated with a building
 * @param distanceDelaunayFromFacade Minimal distance in meters to place Delaunay receivers
 * @param pgConnection Connection to PostGIS
 * @param projectionName Projection name (ex: hexa)
 * @return
 */
static def generateReceivers(Geometry extractionEnvelopeGeometry, Connection h2Connection,
                             double deltaBuildingsReceivers, Map mainConfiguration, ProgressVisitor stepsProgress,
                             double distanceBuildingsReceiverFromFacade, double distanceDelaunayFromFacade, Connection pgConnection, String projectionName) {
    Logger logger = LoggerFactory.getLogger(this.class)
    ProgressVisitor subSteps = stepsProgress.subProcess(4)

    Sql h2Sql = new Sql(h2Connection)
    logger.info("Generate receivers on buildings")

    // Create a building table with KEEP field associated with with buildings with population or linked with erps
    // we will compute all the buildings, but remove receivers afterwards if the building is not erps or hold population
    DataBaseUtilities.parseScript("""
            DROP TABLE IF EXISTS BUILDINGS_FOR_EXPOSURE;
            -- Filter buildings and force 2D as there is accum and union of geometries in Building_Grid script, we can not mix 2D and 3D polygons
            CREATE TABLE BUILDINGS_FOR_EXPOSURE(PK INTEGER NOT NULL PRIMARY KEY, THE_GEOM GEOMETRY, POP FLOAT, HEIGHT FLOAT, KEEP BOOLEAN) AS SELECT PK, ST_Force2D(THE_GEOM) AS THE_GEOM, POP, HEIGHT, (nb_logts_c > 0 OR erps_nature IS NOT NULL) KEEP FROM BUILDINGS;
        """, h2Connection, new EmptyProgressVisitor(), logger)
    def buildingsCountWithPop = h2Sql.firstRow("SELECT COUNT(*) CPT FROM BUILDINGS_FOR_EXPOSURE WHERE KEEP")[0] as Integer
    if(buildingsCountWithPop == 0) {
        logger.warn("No buildings with population found")
        DataBaseUtilities.parseScript("""
            CREATE TABLE RECEIVERS_BUILDINGS(PK INTEGER NOT NULL PRIMARY KEY, THE_GEOM GEOMETRY, POP FLOAT, BUILD_PK INTEGER);
            CREATE INDEX ON RECEIVERS_BUILDINGS(BUILD_PK);
        """, h2Connection, new EmptyProgressVisitor(), logger)
    } else {
        logger.info(ScriptUtilities.execScript(new Building_Grid(), h2Connection,
                [tableBuilding: "BUILDINGS_FOR_EXPOSURE", delta: deltaBuildingsReceivers, height: 4, distance : distanceBuildingsReceiverFromFacade],
                subSteps) as String)

        int numberOfBuildingsWithoutReceivers = h2Sql.firstRow("SELECT COUNT(*) FROM BUILDINGS_FOR_EXPOSURE WHERE KEEP AND PK NOT IN (SELECT DISTINCT BUILD_PK FROM RECEIVERS)")[0] as Integer
        if(numberOfBuildingsWithoutReceivers > 0) {
            logger.warn("{} building${numberOfBuildingsWithoutReceivers > 1 ? 's' : ''} with population or erps does not have receivers", numberOfBuildingsWithoutReceivers)
            h2Sql
                    .rows("SELECT ST_Centroid(B.the_geom) the_geom FROM BUILDINGS_FOR_EXPOSURE B WHERE KEEP AND PK NOT IN (SELECT DISTINCT BUILD_PK FROM RECEIVERS) LIMIT 5")
                    .each {
                        logger.warn("Building without receiver: {}", it.the_geom)
                    }
        }

        DataBaseUtilities.parseScript("""
            -- Remove receivers not associated with a building not concerned by exposure computation
            DELETE FROM RECEIVERS WHERE build_pk NOT IN (SELECT B.PK FROM BUILDINGS_FOR_EXPOSURE B WHERE B.KEEP = TRUE);
            DROP TABLE IF EXISTS RECEIVERS_BUILDINGS;
            -- Rename receivers of buildings
            ALTER TABLE RECEIVERS RENAME TO RECEIVERS_BUILDINGS;            
        """, h2Connection, new EmptyProgressVisitor(), logger)
    }

    logger.info(ScriptUtilities.formatSqlQueryResult(h2Sql, "SELECT MIN(NBRECEIVERS) MIN_RECEIVERS, AVG(NBRECEIVERS) AVG_RECEIVERS, MAX(NBRECEIVERS) MAX_RECEIVERS, SUM(NBRECEIVERS) ALL_RECEIVERS FROM (SELECT build_pk, COUNT(PK) NBRECEIVERS FROM RECEIVERS_BUILDINGS GROUP BY build_pk)", 120))

    logger.info("Generate Delaunay receivers")


    def geometryEwkt = ValueGeometry.getFromGeometry(extractionEnvelopeGeometry).string
    try( Statement st = pgConnection.createStatement()
         ResultSet rs = st.executeQuery("""SELECT ST_Intersection(the_geom, '${geometryEwkt}'::geometry) the_geom FROM cbs_uge_output.ferroviaire_troncon_${projectionName} WHERE ST_Intersects(the_geom, '${geometryEwkt}'::geometry)""" as String)) {
        PostGISUtilities.copyResultSetToDatabase(pgConnection, rs, h2Connection, "RAILS_FOR_DELAUNAY", true, batchSize)
    }
    try (Statement st = pgConnection.createStatement()
         ResultSet rs = st.executeQuery("""SELECT ST_Intersection(the_geom, '${geometryEwkt}'::geometry) the_geom FROM cbs_uge_output.routier_emission_${projectionName} WHERE ST_Intersects(the_geom, '${geometryEwkt}'::geometry)""")) {
        PostGISUtilities.copyResultSetToDatabase(pgConnection, rs, h2Connection, "ROADS_FOR_DELAUNAY", true, batchSize)
    }
    runSqlQuery(h2Connection, """
        DROP TABLE IF EXISTS TRIANGLES, RECEIVERS_DELAUNAY;
        --  Merge noise emission infrastructures for CBS delaunay densification around it
        DROP TABLE IF EXISTS DELAUNAY_SRC_TABLE;
        CREATE TABLE DELAUNAY_SRC_TABLE AS SELECT THE_GEOM FROM RAILS_FOR_DELAUNAY UNION ALL SELECT THE_GEOM FROM ROADS_FOR_DELAUNAY;
        DROP TABLE IF EXISTS RAILS_FOR_DELAUNAY, ROADS_FOR_DELAUNAY;
        CREATE SPATIAL INDEX ON DELAUNAY_SRC_TABLE(THE_GEOM);
        ALTER TABLE DELAUNAY_SRC_TABLE ADD COLUMN PK SERIAL PRIMARY KEY;
        """)



    ScriptUtilities.execScript(new Delaunay_Grid(), h2Connection, [
            fence                           : extractionEnvelopeGeometry,
            tableBuilding                   : "BUILDINGS",
            sourcesTableName                : "DELAUNAY_SRC_TABLE",
            maxCellDist                     : 300,
            skipCellNoSourcesMinimalDistance: 2 * (mainConfiguration.confmaxsrcdist as Double),
            maxArea                         : 500,
            height                          : 4,
            outputTableName                 : "RECEIVERS_DELAUNAY",
            isoSurfaceInBuildings           : true,
            exportTrianglesGeometries       : true,
            "buildingBuffer"                : distanceDelaunayFromFacade,
            roadWidth                       : 3,
            fenceNegativeBuffer             : 0],
            subSteps)

    GeometryMetaData metaData =
            GeometryTableUtilities.getMetaData(h2Connection, "TRIANGLES", "THE_GEOM")

    DataBaseUtilities.parseScript("""
            -- Create index
            CREATE INDEX ON TRIANGLES(PK_1);
            CREATE INDEX ON TRIANGLES(PK_2);
            CREATE INDEX ON TRIANGLES(PK_3);
            -- Copy triangles that are over buildings into another table
            -- It will be used later to fill areas under buildings with the same noise level
            DROP TABLE IF EXISTS TRIANGLES_OVER_BUILDINGS;
            CREATE TABLE TRIANGLES_OVER_BUILDINGS(PK INTEGER NOT NULL PRIMARY KEY, PK_1 INTEGER, PK_2 INTEGER,
             PK_3 INTEGER, THE_GEOM ${metaData.getSQL()}, build_pk INTEGER) AS SELECT T.PK, T.PK_1, T.PK_2, T.PK_3,
                 T.THE_GEOM, MIN(B.PK) PKBAT FROM TRIANGLES T, BUILDINGS B
              WHERE T.THE_GEOM && B.THE_GEOM AND ST_Intersects(B.THE_GEOM, T.THE_GEOM) AND B.ORIGIN = 'building'
              GROUP BY T.PK, T.PK_1, T.PK_2, T.PK_3, T.THE_GEOM;
            CREATE INDEX ON TRIANGLES_OVER_BUILDINGS (build_pk);
            -- Remove triangles that are over buildings
            DELETE FROM TRIANGLES WHERE PK IN (SELECT PK FROM TRIANGLES_OVER_BUILDINGS);
            -- Remove points not referenced by triangles
            DELETE FROM RECEIVERS_DELAUNAY R 
            WHERE NOT EXISTS (SELECT 1 FROM TRIANGLES T WHERE T.PK_1 = R.PK)
              AND NOT EXISTS (SELECT 1 FROM TRIANGLES T WHERE T.PK_2 = R.PK)
              AND NOT EXISTS (SELECT 1 FROM TRIANGLES T WHERE T.PK_3 = R.PK);
            -- Push the new receivers to the global receivers table
            DROP TABLE IF EXISTS RECEIVERS;
            SET @LASTDELAUNAY=(SELECT MAX(PK) FROM RECEIVERS_DELAUNAY);
            -- Keep the original Delaunay PK offset for building receivers.
            -- keepOnlyReceiversInDepartment may delete receivers and lower MAX(PK);
            -- generateBuildingsFacadeExpo must still use the original offset.
            DROP TABLE IF EXISTS RECEIVERS_OFFSET;
            CREATE TABLE RECEIVERS_OFFSET(last_delaunay INTEGER);
            INSERT INTO RECEIVERS_OFFSET VALUES (@LASTDELAUNAY);
            CREATE TABLE RECEIVERS AS SELECT PK, THE_GEOM, 'D' as SOURCE FROM RECEIVERS_DELAUNAY;
            -- For buildings facades without receivers (rare issue with encapsulated buildings)
            -- Create a receiver point on top of the building, it is still better than ignoring the building
            INSERT INTO RECEIVERS_BUILDINGS(the_geom, build_pk) SELECT st_updatez(ST_Centroid(B.the_geom),
             COALESCE(height, 4) + 0.5) the_geom, pk FROM BUILDINGS_FOR_EXPOSURE B
              WHERE KEEP AND PK NOT IN (SELECT DISTINCT BUILD_PK FROM RECEIVERS_BUILDINGS);
            -- Insert receivers buildings table
            INSERT INTO RECEIVERS(PK, THE_GEOM, SOURCE) SELECT PK+@LASTDELAUNAY, THE_GEOM, 'B' FROM RECEIVERS_BUILDINGS;
            -- Create spatial index
            CREATE SPATIAL INDEX ON RECEIVERS(THE_GEOM);
            -- Add primary key
            ALTER TABLE RECEIVERS ALTER COLUMN PK INTEGER NOT NULL;
            ALTER TABLE RECEIVERS ADD PRIMARY KEY (PK);
        """, h2Connection, new EmptyProgressVisitor(), logger)
}

static def fetchDem(Map input, String extractionEnvelopeGeometry, Connection h2Connection, Connection pgConnection, ProgressVisitor stepsProgress) {
    Sql pgSql = new Sql(pgConnection)
    Logger logger = LoggerFactory.getLogger(this.class)
    logger.info("Fetch digital elevation model..")
    def projectionCode = Generate_roads_sources.getSRIDFromTableExtensionName()[input.projectionName as String]
    def fetchTableNamesQuery = """
        SELECT 'd' || lpad(insee_dep, 3, '0') bd_alti
        FROM cbs_uge_input.nm_departement_$projectionCode nldirh
        WHERE ST_Intersects(the_geom, '$extractionEnvelopeGeometry'::geometry);
    """
    def bdAltiTableName = new HashSet<String>()
    pgSql.rows(fetchTableNamesQuery as String).each { row ->
        bdAltiTableName.add(row.bd_alti as String)
    }

    fetchDemFromTableList(stepsProgress, bdAltiTableName, pgConnection, h2Connection, extractionEnvelopeGeometry, input)

}

static def fetchDemFromTableList(ProgressVisitor stepsProgress, HashSet<String> bdAltiTableName, Connection pgConnection, Connection h2Connection, String extractionEnvelopeGeometry, Map input) {
    Logger logger = LoggerFactory.getLogger(ComputePerUUEID.class)
    ProgressVisitor subProgress = stepsProgress.subProcess(bdAltiTableName.size())

    def xyPrecision = 2
    // cm precision
    def zPrecision = 2
    // cm precision

    LongSet seenCoordinates = new LongOpenHashSet(15_000_000);
    bdAltiTableName.forEach { tableName ->
        logger.info("Fetch DEM from table {} and merge into local DEM table..", "bd_alti.${tableName}")
        PostGISUtilities.fetchDemTable(pgConnection, h2Connection, "bd_alti.${tableName}",
                "DEM", extractionEnvelopeGeometry, subProgress, xyPrecision, zPrecision, seenCoordinates)
    }

    // Free memory as the set is no longer needed
    seenCoordinates.clear();
    seenCoordinates = null;

    // Create spatial index
    logger.info("Create spatial index on DEM..")
    JDBCUtilities.createSpatialIndex(h2Connection, TableLocation.parse("DEM",  DBTypes.H2GIS), "THE_GEOM")

    int numPoints = JDBCUtilities.getRowCount(h2Connection, "DEM")
    logger.info("Fetched {} DEM points", numPoints)
    // Enhance DEM points with orography and hydrography ruptures lines
    def tableExt = getDeptCodeFromExt().get(input.projectionName)
    def fetchOroTableQuery = """SELECT st_intersection(geom3d, '$extractionEnvelopeGeometry'::geometry) the_geom
         FROM bd_topo.n_ligne_orographique_bdt_${tableExt}_2023 WHERE ST_Intersects(geom, '$extractionEnvelopeGeometry'::geometry) AND ST_ZMIN(geom3d) > 0"""

    try (Statement st = pgConnection.createStatement()
         ResultSet rs = st.executeQuery(fetchOroTableQuery)) {
        PostGISUtilities.copyResultSetToDatabase(pgConnection, rs, h2Connection, "OROGRAPHIC", true, batchSize)
    }

    DataBaseUtilities.parseScript("""
        -- Enhance DEM points with orography ruptures lines
        INSERT INTO DEM (the_geom) SELECT THE_GEOM FROM ST_Explode('(SELECT ST_TOMULTIPOINT(ST_DENSIFY(the_geom, 5)) THE_GEOM FROM OROGRAPHIC)');
        DROP TABLE OROGRAPHIC;            
        """, h2Connection, new EmptyProgressVisitor(), logger)

    def fetchHydroTableQuery = """SELECT st_intersection(geom3d, '$extractionEnvelopeGeometry'::geometry) the_geom
         FROM bd_topo.n_troncon_hydrographique_bdt_${tableExt}_2023 WHERE ST_Intersects(geom, '$extractionEnvelopeGeometry'::geometry) AND ST_ZMIN(geom3d) > 0 AND position_par_rapport_au_sol = '0'"""

    try (Statement st = pgConnection.createStatement()
         ResultSet rs = st.executeQuery(fetchHydroTableQuery)) {
        PostGISUtilities.copyResultSetToDatabase(pgConnection, rs, h2Connection, "HYDROGRAPHIC", true, batchSize)
    }

    DataBaseUtilities.parseScript("""
        -- Enhance DEM points with hydrography ruptures lines
        INSERT INTO DEM (the_geom) SELECT THE_GEOM FROM ST_Explode('(SELECT ST_TOMULTIPOINT(ST_DENSIFY(the_geom, 5)) THE_GEOM FROM HYDROGRAPHIC)');
        DROP TABLE HYDROGRAPHIC;            
        """, h2Connection, new EmptyProgressVisitor(), logger)

    def srid = Generate_roads_sources.getSRIDFromTableExtensionName()[input.projectionName]


    // Fetch train tracks
    try( Statement st = pgConnection.createStatement()
         ResultSet rs = st.executeQuery("""SELECT * FROM cbs_uge_output.ferroviaire_troncon_${input.projectionName} WHERE ST_Intersects(the_geom, '${extractionEnvelopeGeometry}'::geometry) and pos_sol = '0' AND ST_ZMIN(the_geom) > 0""" as String)) {
        PostGISUtilities.copyResultSetToDatabase(pgConnection, rs, h2Connection, "RAILS_FOR_DEM", true, batchSize)
    }

    DataBaseUtilities.parseScript("CALL UpdateGeometrySRID('RAILS_FOR_DEM', 'THE_GEOM', $srid)", h2Connection, new EmptyProgressVisitor(), logger)

    ScriptUtilities.execScript(new Enrich_DEM_with_rail(), h2Connection, [inputDEM: "DEM",
                                                                          inputRail: "RAILS_FOR_DEM",
                                                                          railWidth: "RAILWIDTH",
                                                                          platformColumn: "PLATFORM"],
            new EmptyProgressVisitor())

    DataBaseUtilities.parseScript("""
         DROP TABLE IF EXISTS DEM;
         ALTER TABLE DEM_ENRICHED RENAME TO DEM;
         """, h2Connection, new EmptyProgressVisitor(), logger)

    // Fetch all roads
    // Enlarge the road width in order to make a platform that would cover the road's noise barriers
    logger.info("Enrich DEM with all roads (pos_sol=0 and neither bridge or tunnel) in the propagation area")
    def roadQuery = """SELECT geom as the_geom, (largeur * (1.5 + 2.0 * (largeur-3.0) / 25.0)) as width
        FROM cbs_uge_input.n_routier_troncon_l_${input.projectionName}
        WHERE ST_Intersects(geom, '${extractionEnvelopeGeometry}'::geometry) AND pos_sol='0' and franchisst is null and not st_zmin(geom) = -1000"""
    try (Statement st = pgConnection.createStatement()
         ResultSet rs = st.executeQuery(roadQuery)) {
        PostGISUtilities.copyResultSetToDatabase(pgConnection, rs, h2Connection, "ROADS_FOR_DEM", true, batchSize)
    }

    ScriptUtilities.execScript(new Enrich_DEM_with_road(), h2Connection, [inputDEM: "DEM", inputRoad: "ROADS_FOR_DEM", roadWidth : "WIDTH", outputSuffix: "ENRICHED", inputSRID: srid], new EmptyProgressVisitor())

    DataBaseUtilities.parseScript("""
         DROP TABLE IF EXISTS DEM;
         ALTER TABLE DEM_ENRICHED RENAME TO DEM;
         """, h2Connection, new EmptyProgressVisitor(), logger)
}

static enrichDemWithRoads(Map input, Connection h2Connection, Connection pgConnection, ProgressVisitor stepsProgress, String posSol, String sqlFilterCondition) {
    Logger logger = LoggerFactory.getLogger(this.class)
    logger.info("Adapting digital elevation model..")
    ProgressVisitor demProgress = stepsProgress.subProcess(2)

    // Fetch road table with altitude with the same pos_sol and envelope, already fetched enriched dem points from roads will be removed
    // Enlarge the road width in order to make a platform that would cover the road's noise barriers
    def roadQuery = """SELECT geom as the_geom, (largeur * (1.5 + 2.0 * (largeur-3.0) / 25.0)) as width
        FROM cbs_uge_input.n_routier_troncon_l_${input.projectionName}
        WHERE $sqlFilterCondition and pos_sol = '$posSol' and (franchisst is null or franchisst = 'Pont') and not st_zmin(geom) = -1000"""
    try( Statement st = pgConnection.createStatement()
         ResultSet rs = st.executeQuery(roadQuery)) {
        PostGISUtilities.copyResultSetToDatabase(pgConnection, rs, h2Connection, "ROADS", true, batchSize)
        demProgress.endStep()
    }

    // Create a new DEM with road platforms
    def srid = Generate_roads_sources.getSRIDFromTableExtensionName()[input.projectionName]
    ScriptUtilities.execScript(new Enrich_DEM_with_road(), h2Connection, [inputDEM: "DEM", inputRoad: "ROADS", roadWidth : "WIDTH", outputSuffix: "ENRICHED", inputSRID: srid], demProgress)

    fixDem(h2Connection)
}

static fixDem(Connection h2Connection) {
    runSqlQuery(h2Connection, """
        -- Remove last DEM points with wrong altitude
        DELETE FROM DEM_ENRICHED WHERE ST_ZMIN(THE_GEOM) = 1000;
    """)
}

static enrichDemWithRails(Map input, Connection h2Connection, Connection pgConnection, String posSol, String sqlFilterCondition) {
    Logger logger = LoggerFactory.getLogger(Thread.currentThread().getName())
    logger.info("Adapting digital elevation model..")

    // Fetch rails table with altitude with the same pos_sol and envelope, already fetched enriched dem points from roads/rails will be removed
    try( Statement st = pgConnection.createStatement()
         ResultSet rs = st.executeQuery("""SELECT * FROM cbs_uge_output.ferroviaire_troncon_${input.projectionName} WHERE $sqlFilterCondition and pos_sol='$posSol' and not st_zmin(the_geom) = -1000""" as String)) {
        PostGISUtilities.copyResultSetToDatabase(pgConnection, rs, h2Connection, "FERROVIAIRE_TRONCON", true, batchSize)
    }

    ScriptUtilities.execScript(new Enrich_DEM_with_rail(), h2Connection, [inputDEM : "DEM",
                                                                          inputRail: "FERROVIAIRE_TRONCON",
                                                                          railWidth: "RAILWIDTH",
                                                                          platformColumn: "PLATFORM"],
            new EmptyProgressVisitor())

    fixDem(h2Connection)
}

static def runSimulation(Map inputs, Map mainConfiguration, DataSource h2DataSource, String posSol, ProgressVisitor stepsProgress) {
    Logger logger = LoggerFactory.getLogger(this.class)
    def totalLength
    def nbReceivers
    try(Connection h2Connection = h2DataSource.getConnection()) {
        Sql h2Sql = new Sql(h2Connection)
        // Fetch the length of the sound source to use local computation if the length of the sources is too short

        totalLength = h2Sql.firstRow("SELECT SUM(ST_Length(the_geom)) FROM LW_SOURCES")[0] as Double

        nbReceivers = JDBCUtilities.getRowCount(h2Connection, "RECEIVERS_FILTERED")
    }

    def slurmTaskCount = inputs.getOrDefault("slurm_task_count", 8) as Integer
    def configurationName = inputs.getOrDefault("configuration_name", "") as String
    def keyPassword = inputs.getOrDefault("key_password", "") as String

    def computeOnHPC = totalLength > lengthMaxLocalComputation && !configurationName.isEmpty() && nbReceivers > maximalReceiversToLocalComputation

    if(!computeOnHPC) {
        try(Connection h2Connection = h2DataSource.getConnection()) {
            ScriptUtilities.execScript(new Noise_level_from_source(),
                    h2Connection, [tableBuilding                 : "BUILDINGS",
                                   tableSources                  : "LW_SOURCES",
                                   tableReceivers                : "RECEIVERS_FILTERED",
                                   tableDEM                      : "DEM_ENRICHED",
                                   tableGroundAbs                : "LANDCOVER_ENRICHED",
                                   tablePeriodAtmosphericSettings: "ATMOSPHERIC_SETTINGS",
                                   confReflOrder                 : mainConfiguration.confreflorder,
                                   confMaxSrcDist                : mainConfiguration.confmaxsrcdist,
                                   confMaxReflDist               : mainConfiguration.confmaxrefldist,
                                   confDiffVertical              : mainConfiguration.confdiffvertical,
                                   confDiffHorizontal            : mainConfiguration.confdiffhorizontal,
                                   confRaysName                  : (inputs.getOrDefault("receiver_rays", "") as String).empty ? "" : "RAYS"
            ],
                    stepsProgress)
            if(nbReceivers == 1) {
                logger.info(ScriptUtilities.formatSqlQueryResult(new Sql(h2Connection), "SELECT '$posSol' pos_sol, * FROM RECEIVERS_LEVEL ORDER BY IDRECEIVER, PERIOD" as String, 120))
            }
        }
    } else {
        new org.noise_planet.covadis.scripts.Slurm.Noise_level_from_source().exec(h2DataSource, [
                               tableBuilding                 : "BUILDINGS",
                               tableSources                  : "LW_SOURCES",
                               tableReceivers                : "RECEIVERS_FILTERED",
                               tableDEM                      : "DEM_ENRICHED",
                               tableGroundAbs                : "LANDCOVER_ENRICHED",
                               tablePeriodAtmosphericSettings: "ATMOSPHERIC_SETTINGS",
                               confReflOrder                 : mainConfiguration.confreflorder,
                               confMaxSrcDist                : mainConfiguration.confmaxsrcdist,
                               confMaxReflDist               : mainConfiguration.confmaxrefldist,
                               confDiffVertical              : mainConfiguration.confdiffvertical,
                               confDiffHorizontal            : mainConfiguration.confdiffhorizontal,
                               configuration_name            : configurationName,
                               key_password                  : keyPassword,
                               slurm_task_count              : slurmTaskCount,
                               use_snapshot                  : inputs.getOrDefault("use_snapshot", false)
        ],
                stepsProgress)
    }
    // Rename output table
    def outputTableName = getReceiversLevelsTableName(posSol)
    try(Connection h2Connection = h2DataSource.getConnection()) {
        Sql h2Sql = new Sql(h2Connection)
        // H2 constraint names are unique within the schema: drop the primary key constraint of the
        // imported table so the next posSol import can re-create it
        def primaryKeyConstraint = h2Sql.firstRow("""SELECT CONSTRAINT_NAME FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS
            WHERE TABLE_SCHEMA = 'PUBLIC' AND TABLE_NAME = 'RECEIVERS_LEVEL' AND CONSTRAINT_TYPE = 'PRIMARY KEY'""")
        if(primaryKeyConstraint != null) {
            h2Connection.createStatement().execute("ALTER TABLE RECEIVERS_LEVEL DROP CONSTRAINT ${primaryKeyConstraint.CONSTRAINT_NAME}")
        }
        DataBaseUtilities.parseScript("""
        DROP TABLE IF EXISTS $outputTableName;
        ALTER TABLE RECEIVERS_LEVEL RENAME TO $outputTableName;
        CREATE INDEX ON $outputTableName ("IDRECEIVER", "PERIOD");
    """, h2Connection, new EmptyProgressVisitor(), logger)
    }
}

static def processLandCover(Map input,Connection pgConnection, String extractionEnvelopeGeometry, Connection h2Connection) {
    Logger logger = LoggerFactory.getLogger(this.class)
    logger.info("Fetch land cover..")
    def landCoverQuery = """SELECT geom as the_geom, idnatsol as pk, natsol_lib as clc_lib, natsol_cno as g 
        FROM cbs_uge_input.c_naturesol_${input.projectionName} 
        WHERE ST_Intersects(geom, '${extractionEnvelopeGeometry}'::geometry) AND NATSOL_CNO > 0"""

    try( Statement st = pgConnection.createStatement()
         ResultSet rs = st.executeQuery(landCoverQuery)) {
        PostGISUtilities.copyResultSetToDatabase(pgConnection, rs, h2Connection, "LANDCOVER", true, batchSize)
    }

    // Apply projection to the table (if issues with copy or table is empty)
    def srid = Generate_roads_sources.getSRIDFromTableExtensionName()[input.projectionName]
    DataBaseUtilities.parseScript("CALL UpdateGeometrySRID('LANDCOVER', 'THE_GEOM', $srid)", h2Connection, new EmptyProgressVisitor(), logger)

    // Fetch train tracks
    try( Statement st = pgConnection.createStatement()
         ResultSet rs = st.executeQuery("""SELECT * FROM cbs_uge_output.ferroviaire_troncon_${input.projectionName} WHERE ST_Intersects(the_geom, '${extractionEnvelopeGeometry}'::geometry) and pos_sol = '0'""" as String)) {
        PostGISUtilities.copyResultSetToDatabase(pgConnection, rs, h2Connection, "RAILS_FOR_LANDCOVER", true, batchSize)
    }

    if(JDBCUtilities.getRowCount(h2Connection, "RAILS_FOR_LANDCOVER") > 0) {
        DataBaseUtilities.parseScript("""
        CALL UpdateGeometrySRID('RAILS_FOR_LANDCOVER', 'THE_GEOM', $srid);
        -- Force Z as it is not used in the landcover script and we may have -1000 or 0 altitude linestring in the database
        UPDATE RAILS_FOR_LANDCOVER SET THE_GEOM = ST_UpdateZ(THE_GEOM, 50);
    """, h2Connection, new EmptyProgressVisitor(), logger)
        logger.info("About to enrich landcover, LANDCOVER srid: {}, RAILS_FOR_LANDCOVER srid: {}",
                GeometryTableUtilities.getSRID(h2Connection, "LANDCOVER"),
                GeometryTableUtilities.getSRID(h2Connection, "RAILS_FOR_LANDCOVER"))

        // Update landcover with train tracks
        ScriptUtilities.execScript(new Enrich_Landcover_with_rail(), h2Connection, [
                inputLandcover: "LANDCOVER",
                gColumn       : "G",
                inputRail     : "RAILS_FOR_LANDCOVER",
                railWidth     : "RAILWIDTH",
                platformColumn: "PLATFORM"
        ])
    } else {
        runSqlQuery(h2Connection, """
            -- No rails for LANDCOVER_ENRICHED
            ALTER TABLE LANDCOVER RENAME TO LANDCOVER_ENRICHED;
        """)
    }
}

/**
 * Fetches atmospheric periods from nearby stations for a given UUEID.
 * @param input The input map containing configuration parameters.
 * @param pgConnection The PostgreSQL database connection.
 * @param location The geometry representing the location for which to fetch the nearest station with atmospheric periods.
 * @param h2Connection The H2 database connection.
 * @param stepsProgress The progress visitor for tracking execution progress.
 */
static def fetchAtmosphericPeriodFromStations(Map input, Connection pgConnection, Geometry location, Connection h2Connection, ProgressVisitor stepsProgress) {
    // tablePeriodAtmosphericSettings — Atmospheric settings table name for each time period
    Logger logger = LoggerFactory.getLogger(this.class)
    logger.info("Fetch nearest atmospheric points periods for location: {}", location)
    String locationWKT = ValueGeometry.getFromGeometry(location).string

    def atmosphericQuery = """
        SELECT a.*, ST_Distance(a.the_geom, ST_GeomFromEWKT('$locationWKT')) as distance_station
        FROM cbs_uge_input.nm_stations_${input.projectionName} a
        ORDER BY a.the_geom <-> ST_GeomFromEWKT('$locationWKT') LIMIT 1
    """
    try( Statement st = pgConnection.createStatement()
         ResultSet rs = st.executeQuery(atmosphericQuery)) {
        PostGISUtilities.copyResultSetToDatabase(pgConnection, rs, h2Connection, "ATMOSPHERIC", true, batchSize)
    }

    def sql = new Sql(h2Connection)
    def distanceStation = sql.firstRow("SELECT distance_station FROM ATMOSPHERIC")
    logger.info("Distance of ${location} to nearest station: ${Math.round(distanceStation.distance_station as double)} m")

    DataBaseUtilities.parseScript("""
        DROP TABLE IF EXISTS ATMOSPHERIC_SETTINGS;
        CREATE TABLE ATMOSPHERIC_SETTINGS(
            PERIOD VARCHAR,
            WINDROSE varchar,
            TEMPERATURE NUMERIC,
            PRESSURE NUMERIC,
            HUMIDITY NUMERIC,
            GDISC BOOLEAN DEFAULT TRUE,
            PRIME2520 BOOLEAN DEFAULT FALSE
        );
        -- Insert time periods for Atmospheric settings table
        INSERT INTO ATMOSPHERIC_SETTINGS (PERIOD, WINDROSE, TEMPERATURE, PRESSURE, HUMIDITY)
        SELECT 
            'D', 
            CONCAT_WS(',', ROUND(pfav_6_18_20, 2), ROUND(pfav_6_18_40, 2), ROUND(pfav_6_18_60, 2), ROUND(pfav_6_18_80, 2), ROUND(pfav_6_18_100, 2), ROUND(pfav_6_18_120, 2),
             ROUND(pfav_6_18_140, 2), ROUND(pfav_6_18_160, 2), ROUND(pfav_6_18_180, 2), ROUND(pfav_6_18_200, 2), ROUND(pfav_6_18_220, 2), ROUND(pfav_6_18_240, 2), ROUND(pfav_6_18_260, 2),
              ROUND(pfav_6_18_280, 2), ROUND(pfav_6_18_300, 2), ROUND(pfav_6_18_320, 2), ROUND(pfav_6_18_340, 2), ROUND(pfav_6_18_0, 2)), 
            temp_6_18, 
            101325, 
            hygro_6_18 * 100 
        FROM ATMOSPHERIC; 
        
        INSERT INTO ATMOSPHERIC_SETTINGS (PERIOD, WINDROSE, TEMPERATURE, PRESSURE, HUMIDITY)
        SELECT 
            'E', 
            CONCAT_WS(',', ROUND(pfav_18_22_20, 2), ROUND(pfav_18_22_40, 2), ROUND(pfav_18_22_60, 2), ROUND(pfav_18_22_80, 2), ROUND(pfav_18_22_100, 2), ROUND(pfav_18_22_120, 2),
             ROUND(pfav_18_22_140, 2), ROUND(pfav_18_22_160, 2), ROUND(pfav_18_22_180, 2), ROUND(pfav_18_22_200, 2), ROUND(pfav_18_22_220, 2), ROUND(pfav_18_22_240, 2),
              ROUND(pfav_18_22_260, 2), ROUND(pfav_18_22_280, 2), ROUND(pfav_18_22_300, 2), ROUND(pfav_18_22_320, 2), ROUND(pfav_18_22_340, 2), ROUND(pfav_18_22_0, 2)),
            temp_18_22, 
            101325, 
            hygro_18_22 * 100 
        FROM ATMOSPHERIC;    

        INSERT INTO ATMOSPHERIC_SETTINGS (PERIOD, WINDROSE, TEMPERATURE, PRESSURE, HUMIDITY)
        SELECT 
            'N', 
            CONCAT_WS(',', ROUND(pfav_22_6_20, 2), ROUND(pfav_22_6_40, 2), ROUND(pfav_22_6_60, 2), ROUND(pfav_22_6_80, 2), ROUND(pfav_22_6_100, 2), ROUND(pfav_22_6_120, 2),
             ROUND(pfav_22_6_140, 2), ROUND(pfav_22_6_160, 2), ROUND(pfav_22_6_180, 2), ROUND(pfav_22_6_200, 2), ROUND(pfav_22_6_220, 2), ROUND(pfav_22_6_240, 2), ROUND(pfav_22_6_260, 2),
              ROUND(pfav_22_6_280, 2), ROUND(pfav_22_6_300, 2), ROUND(pfav_22_6_320, 2), ROUND(pfav_22_6_340, 2), ROUND(pfav_22_6_0, 2)),
            temp_22_6, 
            101325, 
            hygro_22_6 * 100 
        FROM ATMOSPHERIC;

        DROP TABLE ATMOSPHERIC;
    """, h2Connection, new EmptyProgressVisitor(), logger)

    logger.info( ScriptUtilities.formatSqlQueryResult(sql, "SELECT PERIOD, WINDROSE, TEMPERATURE, PRESSURE, HUMIDITY FROM ATMOSPHERIC_SETTINGS", 120))

}

def fetchTrafficSources(Map input, Connection pgConnection, String uueid, Connection h2Connection, String posSol) {
    Logger logger = LoggerFactory.getLogger(this.class)
    logger.info("Fetch roads..")
    def roadsQuery = """SELECT * FROM cbs_uge_output.routier_emission_${input.projectionName} WHERE uueid = '$uueid' AND pos_sol='$posSol' AND (franchisst IS NULL OR franchisst = 'Pont')"""
    try( Statement st = pgConnection.createStatement()
         ResultSet rs = st.executeQuery(roadsQuery)) {
        PostGISUtilities.copyResultSetToDatabase(pgConnection, rs, h2Connection, "LW_SOURCES", true, batchSize)
    }
}

def fetchTrainSources(Map input, Connection pgConnection, String uueid, Connection h2Connection, String posSol) {
    Logger logger = LoggerFactory.getLogger(this.class)
    logger.info("Fetch train sources..")
    try( Statement st = pgConnection.createStatement()
         ResultSet rs = st.executeQuery("""SELECT fe.* FROM cbs_uge_output.ferroviaire_emission_${input.projectionName} fe INNER JOIN cbs_uge_output.ferroviaire_troncon_${input.projectionName} ft ON (fe.pk_section = ft.pk_section) WHERE uueid = '$uueid' AND pos_sol='$posSol'""")) {
        PostGISUtilities.copyResultSetToDatabase(pgConnection, rs, h2Connection, "LW_SOURCES", true, batchSize)
    }
}

static void generateDebugReceiver(Connection h2Connection, Map input){
    Logger logger = LoggerFactory.getLogger(ComputePerUUEID.class)
    GeometryMetaData metaData =
            GeometryTableUtilities.getMetaData(h2Connection, "RECEIVERS", "THE_GEOM")
    // receiver_rays could be a multipoint
    DataBaseUtilities.parseScript("""
            DROP TABLE IF EXISTS RECEIVERS_FILTERED, DEBUG_RECEIVER;            
            CREATE TABLE DEBUG_RECEIVER(THE_GEOM GEOMETRY) AS SELECT '${input.receiver_rays}'::geometry;
            CREATE TABLE RECEIVERS_FILTERED(pk int not null primary key, the_geom ${metaData.getSQL()}, REFL_IGNOR double) AS SELECT EXPLOD_ID, THE_GEOM, 0 FROM ST_EXPLODE('DEBUG_RECEIVER');
        """, h2Connection, new EmptyProgressVisitor(), logger)
}

/**
 * Generates filtered receivers based on road geometries.
 * @param h2Connection The H2 database connection.
 * @param logger The logger instance.
 * @param posSol The position solution.
 * @param h2Sql The H2 SQL instance.
 * @param maxSourceDistance The maximum source distance.
 * @param distanceReceiverIgnoreFacade Distance in meters to ignore reflection when the receivers are associated with a building
 * @return True if receivers were found, false otherwise.
 */
static boolean GenerateReceiversFiltered(Connection h2Connection, Logger logger, String posSol, double maxSourceDistance, double distanceReceiverIgnoreFacade) {
    Sql h2Sql = new Sql(h2Connection)
    if (JDBCUtilities.getRowCount(h2Connection, "LW_SOURCES") == 0) {
        logger.info("No sound sources found for pos_sol = {}", posSol)
        return false
    }

    // Filter receivers only reachable from the roads geometries

    GeometryMetaData metaData =
            GeometryTableUtilities.getMetaData(h2Connection, "RECEIVERS", "THE_GEOM")

    logger.info("Receivers before filtering {}", h2Sql.firstRow("SELECT COUNT(*) FROM RECEIVERS")[0])

    runSqlQuery(h2Connection, """
        CREATE SPATIAL INDEX ON LW_SOURCES(THE_GEOM);
        DROP TABLE IF EXISTS RECEIVERS_FILTERED;
        CREATE TABLE RECEIVERS_FILTERED(pk int not null primary key, the_geom ${metaData.getSQL()}, REFL_IGNOR DOUBLE) AS SELECT PK, THE_GEOM, CASE WHEN SOURCE = 'B' THEN $distanceReceiverIgnoreFacade ELSE 0 END from RECEIVERS R 
            WHERE exists (select 1 from LW_SOURCES LW where LW.THE_GEOM && st_expand(R.THE_geom, $maxSourceDistance) AND ST_Distance(LW.THE_GEOM, R.THE_GEOM) <= $maxSourceDistance limit 1);
    """)
    int receiverCount = h2Sql.firstRow("SELECT COUNT(*) FROM RECEIVERS_FILTERED")[0] as Integer
    logger.info("Receivers after filtering {}", receiverCount)
    return receiverCount > 0
}

/**
 * Fetches buildings within the specified envelope.
 * @param input The input map.
 * @param pgConnection The PostgreSQL database connection.
 * @param extractionEnvelopeGeometry The extraction envelope geometry.
 * @param h2Connection The H2 database connection.
 * @param stepsProgress The progress visitor.
 * @param wallAlpha The wall absorption coefficient to set to all buildings
 */
static fetchBuildings(Map input, Connection pgConnection, String extractionEnvelopeGeometry, Connection h2Connection, ProgressVisitor stepsProgress, double wallAlpha) {
    Logger logger = LoggerFactory.getLogger(this.class)
    logger.info("Fetch buildings..")
    def projectionName = input.projectionName
    def tableQuery = """SELECT ST_Force2D(b.geom3d) as the_geom, b.bat_haut as height, b.idbat, COALESCE(p.pop_bat, 0) as pop, COALESCE(b.nb_logts_c, 0) as nb_logts_c, b.bat_idtopo, bs.erps_nature, s.iderps
             FROM cbs_uge_input.c_batiment_s_${projectionName} b 
                LEFT JOIN cbs_uge_input.c_population_${projectionName} p ON b.idbat = p.idbat  
                LEFT JOIN cbs_uge_input.c_correspond_batiment_batimentsensible_${projectionName} s ON b.idbat = s.idbat
                LEFT JOIN cbs_uge_input.c_batimentsensible_${projectionName} bs ON s.iderps = bs.iderps
             WHERE ST_Intersects(b.geom3d, '${extractionEnvelopeGeometry}'::geometry)"""

    try( Statement st = pgConnection.createStatement()
         ResultSet rs = st.executeQuery(tableQuery)) {
        PostGISUtilities.copyResultSetToDatabase(pgConnection, rs, h2Connection, "BUILDINGS", true, batchSize)
    }
    DataBaseUtilities.parseScript("""
                CREATE SPATIAL INDEX ON BUILDINGS (THE_GEOM);
                ALTER TABLE buildings ADD COLUMN g float DEFAULT $wallAlpha;
                """, h2Connection, new EmptyProgressVisitor(), logger)

    try (Statement st = pgConnection.createStatement()
         ResultSet rs = st.executeQuery("""SELECT ST_Force2D(ST_CollectionHomogenize(geom)) as the_geom,
 hauteur as height, propriete, materiau1, idprotacou FROM cbs_uge_input.n_routier_protection_acoustique_${projectionName} AS nrpah
                                         WHERE ST_Intersects(geom, '${extractionEnvelopeGeometry}'::geometry)""")) {
        PostGISUtilities.copyResultSetToDatabase(pgConnection, rs, h2Connection, "ROADS_BARRIERS", true, batchSize)
    }

    try (Statement st = pgConnection.createStatement()
         ResultSet rs = st.executeQuery("""SELECT ST_Force2D(ST_CollectionHomogenize(geom)) as the_geom,
 hauteur as height, propriete, materiau1, idprotacou FROM cbs_uge_input.n_ferroviaire_protection_acoust AS nrpah
                                         WHERE ST_Intersects(geom, '${extractionEnvelopeGeometry}'::geometry)""")) {
        PostGISUtilities.copyResultSetToDatabase(pgConnection, rs, h2Connection, "TRAIN_BARRIERS", true, batchSize)
    }
    //remove constraint on geometry type
    // add barriers with densification 1 meter (will follow the dem)
    // remove Z of buildings (will use HEIGHT field)
    DataBaseUtilities.parseScript("""


        ALTER TABLE ROADS_BARRIERS ADD COLUMN G float DEFAULT 0;
        ALTER TABLE TRAIN_BARRIERS ADD COLUMN G float DEFAULT 0;
    
        UPDATE TRAIN_BARRIERS SET G = 0.7 WHERE propriete = 'Absorbant';
        UPDATE ROADS_BARRIERS SET G = 0.7 WHERE propriete = '01';
        UPDATE ROADS_BARRIERS SET G = 0.7 WHERE (propriete = '00' or propriete = '99') AND (materiau1 = '01' or materiau1 = '04' or materiau1 = '06');
        
        DROP TABLE IF EXISTS BUILDINGS_BARRIER_EXPLODED;
        CREATE TABLE BUILDINGS_BARRIER_EXPLODED AS SELECT * FROM ST_EXPLODE('(SELECT ST_ToMultiSegments(st_densify(the_geom, $barrier_length)) the_geom, height, G, idprotacou FROM ROADS_BARRIERS)');
        INSERT INTO BUILDINGS_BARRIER_EXPLODED SELECT * FROM ST_EXPLODE('(SELECT ST_ToMultiSegments(st_densify(the_geom, $barrier_length)) the_geom, height, G, idprotacou FROM TRAIN_BARRIERS)');
       
        -- Use generic type in order to mix polygon and linestring
        ALTER TABLE BUILDINGS ALTER COLUMN the_geom GEOMETRY;
        
        -- FORCE BUILDINGS geometry to 2D, always use the HEIGHT field
        UPDATE BUILDINGS SET THE_GEOM = ST_Force2D(THE_GEOM);
        
        -- Insert train/roads barriers into BUILDINGS table..
        ALTER TABLE BUILDINGS ADD COLUMN origin varchar DEFAULT 'building';
        INSERT INTO BUILDINGS(the_geom, height, G, origin, pop, idbat, bat_idtopo) SELECT the_geom, height, G, 'road', 0, '', idprotacou from BUILDINGS_BARRIER_EXPLODED;
        CREATE INDEX ON BUILDINGS (ORIGIN);
        DROP TABLE ROADS_BARRIERS, BUILDINGS_BARRIER_EXPLODED, TRAIN_BARRIERS;
        """, h2Connection, new EmptyProgressVisitor(), logger)

    ScriptUtilities.execScript(new Add_Primary_Key(), h2Connection, [tableName: "BUILDINGS", pkName: "PK"], stepsProgress)
}

static Map getDeptCodeFromExt() {
    return  ["hexa": '000', "guad": '971', "guya": '973', "mart": '972', "reun": '974' ]
}

@CompileStatic
static void runSqlQuery(Connection connection, String query, ProgressVisitor progressVisitor = new EmptyProgressVisitor()) {
    // We use Thread.currentThread().getName() because it holds the current JOBID
    Logger logger = LoggerFactory.getLogger(Thread.currentThread().getName())
    DataBaseUtilities.parseScript(query, connection, progressVisitor, logger)
}

enum NoiseSource { ROAD, HIGH_SPEED_TRAIN, CONVENTIONAL_TRAIN }

/**
 *
 * @param pgConnection
 * @param uueid
 * @return
 */
static NoiseSource fetchSourceType(Connection pgConnection, String uueid) {
    if(isRoadUUEID(uueid)) {
        return NoiseSource.ROAD
    } else {
        Sql pgSql = new Sql(pgConnection)
        def typeLigne = pgSql.firstRow("SELECT typeligne from cbs_uge_input.n_ferroviaire_ligne fl where fl.uueid = $uueid").typeligne as String
        return "01" == typeLigne ? NoiseSource.HIGH_SPEED_TRAIN : NoiseSource.CONVENTIONAL_TRAIN
    }
}