package org.noise_planet.covadis.scripts.CBS

import groovy.sql.Sql
import org.h2gis.api.ProgressVisitor
import org.h2gis.utilities.JDBCUtilities
import org.noise_planet.covadis.webserver.database.PostGISUtilities
import org.slf4j.Logger
import org.slf4j.LoggerFactory

import javax.sql.DataSource
import java.sql.Connection
import java.util.concurrent.CancellationException

title = 'Full NoiseModelling computation for all UUEIDs one by one'
description = 'Runs ComputePerUUEID sequentially for every UUEID of the selected projection. ' +
        'Each UUEID is processed one at a time so HPC transfers and result downloads are never run concurrently. ' +
        'Already computed UUEIDs are skipped and failures are logged without stopping the remaining UUEIDs.'

inputs = [
        projectionName           : [
                name         : "Projection name",
                title        : "Projection name",
                description  : "Projection name",
                allowedValues: ["hexa", "guad", "guya", "mart", "reun"],
                type         : String.class
        ],
        conf                     : [
                title      : "Configuration identifier",
                name       : "Configuration identifier",
                description: "Configuration identifier defined in cbs_uge_input.nm_conf ",
                type       : Integer.class
        ],
        configuration_name       : [
                name       : 'HPC Configuration Name',
                title      : 'HPC Configuration Name',
                description: 'Slurm SSH access configuration name written through Write_HPC_Settings WPS Script',
                min        : 0, max: 1,
                type       : String.class
        ],
        key_password             : [
                name       : 'SSH Private Key password',
                title      : 'SSH Private Key password',
                description: 'Optional private key password',
                min        : 0, max: 1,
                type       : String.class
        ],
        slurm_task_count         : [
                name       : 'Slurm task count',
                title      : 'Slurm task count',
                description: 'Number of parallel jobs for the computation on the Slurm server.',
                default    : 8,
                type       : Integer.class
        ],
        upload_receivers_level   : [
                name       : 'Upload receivers levels',
                title      : 'Upload receivers levels',
                description: 'Upload the table cbs_uge_output.RECEIVERS_LEVEL_POS containing the noise levels of all receivers (lot of rows)',
                type       : Boolean.class,
                default    : false
        ],
        use_snapshot             : [
                name       : 'Snapshot NoiseModelling container',
                title      : 'Use the snapshot version of NoiseModelling on the slurm HPC instead of the latest release',
                description: 'Use the snapshot version of NoiseModelling on the slurm HPC instead of the latest release. ' +
                        'This option is only used when running the noise propagation on the HPC cluster.',
                default    : false,
                type       : Boolean.class
        ],
        pause_between_uueids_seconds: [
                name       : 'Pause between UUEIDs (seconds)',
                title      : 'Pause between UUEIDs (seconds)',
                description: 'Optional pause in seconds after each UUEID before starting the next one. ' +
                        'Useful to let remote Slurm resources and result downloads settle.',
                default    : 0,
                type       : Integer.class
        ]
]

outputs = [result: [name: 'Result output string', title: 'Result output string', description: 'Result table name. Can be used as input for another WPS process', type: String.class]]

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
            postgisConfig['port'].toString(), postgisConfig['database_name'] as String, postgisConfig['host'] as String);
         Connection pgConnection = dataSource.getConnection()) {
        logger.info("Connected to PostgreSQL database")
        pgConnection.setAutoCommit(true)
        Sql sql = new Sql(pgConnection)

        boolean lockAcquired = sql.firstRow("SELECT pg_try_advisory_lock(hashtext('covadis_compute_all_uueid'))")[0] as Boolean
        if (!lockAcquired) {
            throw new IllegalStateException("Another ComputeAllUUEID job is already running")
        }
        logger.info("Acquired exclusive ComputeAllUUEID lock")

        List<String> uueids = new ArrayList<>()
        ComputePerUUEID.listUUEID("%", sql, input, uueids)
        uueids.sort()

        if (uueids.isEmpty()) {
            logger.info("No UUEID found for projection {}", input.projectionName)
            return [result: "OK"]
        }
        logger.info("Found {} UUEID(s) to process sequentially", uueids.size())

        long pauseMs = Math.max(0L, (input.get("pause_between_uueids_seconds") ?: 0) as Long) * 1000L
        ProgressVisitor uueidProgress = progress.subProcess(uueids.size())
        List<String> failedUUEIDs = new ArrayList<>()
        int computedCount = 0
        int skippedCount = 0

        uueids.eachWithIndex { String uueid, int index ->
            if (progress.isCanceled()) {
                throw new CancellationException("The job has been canceled as requested by the user")
            }
            Map singleInput = new HashMap(input)
            singleInput.put("uueid_pattern", uueid)
            if (ComputePerUUEID.isUUEIDAlreadyComputed(pgConnection, uueid, singleInput)) {
                logger.info("UUEID {}/{} already computed, skipping: {}", index + 1, uueids.size(), uueid)
                skippedCount++
            } else {
                logger.info("Computing UUEID {}/{}: {}", index + 1, uueids.size(), uueid)
                try {
                    new ComputePerUUEID().exec(connection, singleInput, uueidProgress)
                    computedCount++
                } catch (Exception ex) {
                    logger.error("Computation failed for UUEID ${uueid}, continuing with next UUEID", ex)
                    failedUUEIDs.add(uueid)
                }
            }
            uueidProgress.endStep()
            if (pauseMs > 0 && index < uueids.size() - 1) {
                try {
                    Thread.sleep(pauseMs)
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt()
                    throw new CancellationException("The job has been interrupted")
                }
            }
        }

        logger.info("ALL UUEID computation finished: {} computed, {} skipped, {} failed",
                computedCount, skippedCount, failedUUEIDs.size())
        if (!failedUUEIDs.isEmpty()) {
            logger.error("Failed UUEID(s): {}", failedUUEIDs.join(", "))
        }

        return [result: "OK"]
    }
}
