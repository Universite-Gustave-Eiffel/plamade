package org.noise_planet.covadis.scripts.CBS

import groovy.sql.Sql
import org.h2gis.api.EmptyProgressVisitor
import org.h2gis.api.ProgressVisitor
import org.h2gis.utilities.JDBCUtilities
import org.noise_planet.covadis.webserver.database.PostGISUtilities
import org.slf4j.Logger
import org.slf4j.LoggerFactory

import javax.sql.DataSource
import java.sql.Connection
import java.util.concurrent.Callable
import java.util.concurrent.CancellationException
import java.util.concurrent.CompletionService
import java.util.concurrent.ExecutionException
import java.util.concurrent.ExecutorCompletionService
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.concurrent.ThreadFactory
import java.util.concurrent.TimeUnit

title = 'Full NoiseModelling computation for all UUEIDs'
description = 'Runs ComputePerUUEID for every UUEID of the selected projection. ' +
        'Already computed UUEIDs are skipped and failures are logged without stopping the remaining UUEIDs. ' +
        'UUEIDs can be processed sequentially (max_parallel_uueids=1) or in parallel with a bounded pool. ' +
        'The number of concurrent Slurm result downloads is bounded by max_parallel_uueids.'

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
                description: 'Number of parallel Slurm tasks (nodes) for each UUEID computation.',
                default    : 8,
                type       : Integer.class
        ],
        max_parallel_uueids      : [
                name       : 'Max parallel UUEIDs',
                title      : 'Max parallel UUEIDs',
                description: 'Number of UUEIDs processed concurrently. Peak Slurm nodes is max_parallel_uueids * slurm_task_count, ' +
                        'and at most max_parallel_uueids Slurm downloads/imports run at the same time. Default 1 keeps the computation sequential.',
                default    : 1,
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
                description: 'Optional pause in seconds after each completed UUEID before scheduling another one. ' +
                        'Useful to let remote Slurm resources and result downloads settle.',
                default    : 0,
                type       : Integer.class
        ]
]

outputs = [result: [name: 'Result output string', title: 'Result output string', description: 'Result table name. Can be used as input for another WPS process', type: String.class]]

def exec(DataSource dataSource, Map input, ProgressVisitor progress) {
    Logger logger = LoggerFactory.getLogger(this.class)

    def postgisConfig
    try (Connection setupConnection = dataSource.getConnection()) {
        Sql h2sql = new Sql(setupConnection)
        if (!JDBCUtilities.tableExists(setupConnection, "POSTGIS_CONFIGURATION")) {
            throw new RuntimeException("The table POSTGIS_CONFIGURATION does not exist. Please run the Write_PostGIS_Settings process first to create and fill this table with the connection settings to the PostGIS database.")
        }
        postgisConfig = h2sql.firstRow("SELECT * FROM POSTGIS_CONFIGURATION")
    }

    try (DataSource postgisDataSource = PostGISUtilities.createPostgisDataSource(
            postgisConfig['user_name'] as String,
            postgisConfig['password'] as String,
            postgisConfig['port'].toString(), postgisConfig['database_name'] as String, postgisConfig['host'] as String);
         Connection pgConnection = postgisDataSource.getConnection()) {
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

        ProgressVisitor uueidProgress = progress.subProcess(uueids.size())
        List<String> pendingUUEIDs = new ArrayList<>()
        int skippedCount = 0
        logger.info("Pre-scanning {} UUEID(s) against already computed results..", uueids.size())
        Set<String> alreadyComputedUUEIDs = ComputePerUUEID.getAlreadyComputedUUEIDs(pgConnection, input)
        uueids.each { String uueid ->
            if (alreadyComputedUUEIDs.contains(uueid)) {
                skippedCount++
            } else {
                pendingUUEIDs.add(uueid)
            }
            uueidProgress.endStep()
        }
        logger.info("Pre-scan finished: {} already computed, {} pending", skippedCount, pendingUUEIDs.size())

        if (pendingUUEIDs.isEmpty()) {
            logger.info("ALL UUEID computation finished: 0 computed, {} skipped, 0 failed", skippedCount)
            return [result: "OK"]
        }

        int maxParallel = parsePositiveInt(input.get("max_parallel_uueids"), 1)
        maxParallel = Math.min(maxParallel, pendingUUEIDs.size())
        int slurmTaskCount = parsePositiveInt(input.get("slurm_task_count"), 8)
        long pauseMs = Math.max(0L, parseNonNegativeInt(input.get("pause_between_uueids_seconds"), 0)) * 1000L
        logger.info("Processing {} pending UUEID(s) with max {} parallel UUEID(s), {} Slurm task(s) each => up to {} node(s)",
                pendingUUEIDs.size(), maxParallel, slurmTaskCount, maxParallel * slurmTaskCount)

        String jobThreadName = Thread.currentThread().name
        ThreadFactory threadFactory = new ThreadFactory() {
            @Override
            Thread newThread(Runnable runnable) {
                Thread thread = new Thread(runnable, jobThreadName)
                thread.setDaemon(true)
                return thread
            }
        }

        List<String> failedUUEIDs = new ArrayList<>()
        int computedCount = 0
        ExecutorService executor = Executors.newFixedThreadPool(maxParallel, threadFactory)
        CompletionService<Map> completionService = new ExecutorCompletionService<>(executor)
        Map<Future, String> futures = new HashMap<>()
        try {
            int nextIndex = 0
            int inFlight = 0
            while (nextIndex < pendingUUEIDs.size() || inFlight > 0) {
                if (progress.isCanceled()) {
                    executor.shutdownNow()
                    throw new CancellationException("The job has been canceled as requested by the user")
                }
                while (inFlight < maxParallel && nextIndex < pendingUUEIDs.size()) {
                    String uueid = pendingUUEIDs.get(nextIndex)
                    logger.info("Computing UUEID {}/{}: {}", nextIndex + 1, pendingUUEIDs.size(), uueid)
                    nextIndex++
                    final String currentUUEID = uueid
                    Future<Map> future = completionService.submit({
                        try (Connection workerConnection = dataSource.getConnection()) {
                            Map singleInput = new HashMap(input)
                            singleInput.put("uueid_pattern", currentUUEID)
                            singleInput.put("_skip_computed_check", true)
                            new ComputePerUUEID().exec(workerConnection, singleInput, new EmptyProgressVisitor())
                            return [uueid: currentUUEID]
                        } catch (Exception ex) {
                            return [uueid: currentUUEID, error: ex]
                        }
                    } as Callable)
                    futures.put(future, uueid)
                    inFlight++
                }

                Future<Map> done
                try {
                    done = completionService.poll(1, TimeUnit.SECONDS)
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt()
                    executor.shutdownNow()
                    throw new CancellationException("The job has been interrupted")
                }
                if (done == null) {
                    continue
                }
                inFlight--
                String uueid = futures.remove(done)
                try {
                    Map result = done.get()
                    if (result?.error != null) {
                        logger.error("Computation failed for UUEID ${uueid}, continuing with next UUEID", result.error as Throwable)
                        failedUUEIDs.add(uueid)
                    } else {
                        computedCount++
                    }
                } catch (Exception ex) {
                    Throwable cause = ex instanceof ExecutionException && ex.cause != null ? ex.cause : ex
                    logger.error("Computation failed for UUEID ${uueid}, continuing with next UUEID", cause)
                    failedUUEIDs.add(uueid)
                }
                uueidProgress.endStep()
                if (pauseMs > 0 && (nextIndex < pendingUUEIDs.size() || inFlight > 0)) {
                    try {
                        Thread.sleep(pauseMs)
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt()
                        executor.shutdownNow()
                        throw new CancellationException("The job has been interrupted")
                    }
                }
            }
        } finally {
            executor.shutdownNow()
        }

        logger.info("ALL UUEID computation finished: {} computed, {} skipped, {} failed",
                computedCount, skippedCount, failedUUEIDs.size())
        if (!failedUUEIDs.isEmpty()) {
            logger.error("Failed UUEID(s): {}", failedUUEIDs.join(", "))
        }

        return [result: "OK"]
    }
}

static int parsePositiveInt(Object value, int defaultValue) {
    if (value == null || value.toString().trim().isEmpty()) {
        return defaultValue
    }
    return Math.max(1, Integer.parseInt(value.toString().trim()))
}

static int parseNonNegativeInt(Object value, int defaultValue) {
    if (value == null || value.toString().trim().isEmpty()) {
        return defaultValue
    }
    return Math.max(0, Integer.parseInt(value.toString().trim()))
}
