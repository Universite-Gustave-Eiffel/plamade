/**
 * NoiseModelling is an open-source tool designed to produce environmental noise maps on very large urban areas. It can be used as a Java library or be controlled through a user friendly web interface.
 *
 * This version is developed by the DECIDE team from the Lab-STICC (CNRS) and by the Mixt Research Unit in Environmental Acoustics (Université Gustave Eiffel).
 * <http://noise-planet.org/noisemodelling.html>
 *
 * NoiseModelling is distributed under GPL 3 license. You can read a copy of this License in the file LICENCE provided with this software.
 *
 * Contact: contact@noise-planet.org
 *
 */
package org.noise_planet.covadis.scripts.Slurm

import groovy.json.JsonSlurper
import groovy.sql.Sql
import groovy.transform.CompileStatic
import groovy.transform.Field
import org.apache.sshd.scp.client.ScpClient
import org.apache.sshd.scp.client.ScpClientCreator
import org.apache.sshd.scp.common.helpers.ScpTimestampCommandDetails
import org.h2gis.api.ProgressVisitor
import org.h2gis.utilities.dbtypes.DBTypes
import org.noise_planet.covadis.webserver.slurm.*
import org.noise_planet.covadis.webserver.utilities.FileUtilities
import org.noise_planet.covadis.webserver.utilities.ScriptUtilities
import org.noise_planet.noisemodelling.jdbc.NoiseMapDatabaseParameters
import org.slf4j.Logger
import org.slf4j.LoggerFactory

import javax.sql.DataSource
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.FileTime
import java.nio.file.attribute.PosixFilePermissions
import java.sql.Connection
import java.sql.ResultSet
import java.sql.Statement
import java.time.LocalDateTime
import java.time.ZoneOffset
import java.util.concurrent.CancellationException
import java.util.concurrent.Semaphore
import java.util.concurrent.atomic.AtomicLong
import java.util.regex.Matcher
import java.util.regex.Pattern
import java.util.zip.GZIPOutputStream

title = 'Computes the propagation from the sounds sources to the receivers'
description = '&#10145;&#65039; Computes the propagation from the sounds sources to the receivers location using the noise emission table on a remote HPC cluster using Slurm for job management.' +
        '<hr>' +
        '&#127757; Tables must be projected in a metric coordinate system (SRID). Use "Change_SRID" WPS Block if needed. </br></br>' +
        '&#x2705; The output table are called: <b> RECEIVERS_LEVEL </b> </br></br>' +
        'The output table contain: </br> <ul>' +
        '<li><b> IDRECEIVER</b>: receiver an identifier (INTEGER) linked to RECEIVERS table primary key</li>' +
        '<li><b> IDSOURCE</b>: source identifier (INTEGER) linked to SOURCES_GEOM primary key. Only if Keep source id is checked.</li>' +
        '<li><b> PERIOD </b>: Time period (VARCHAR) ex. L D E and DEN. Only if you provide emission power to sources or the atmospheric settings table.</li>' +
        '<li><b> THE_GEOM </b>: the 3D geometry of the receivers with the Z as the altitude (POINTZ)</li>' +
        '<li><b> Hz63, Hz125, Hz250, Hz500, Hz1000,Hz2000, Hz4000, Hz8000 </b>: 8 columns giving the sound level for each octave band (FLOAT)</li></ul>'

inputs = [
        tableBuilding           : [
                name       : 'Buildings table name',
                title      : 'Buildings table name',
                description: '&#127968; Name of the Buildings table</br> </br>' +
                        'The table must contain: </br><ul>' +
                        '<li><b> THE_GEOM </b>: the 2D or 3D geometry of the building (POLYGON, MULTIPOLYGON or LINESTRING). If the geometry is 2D then the *HEIGHT* column is mandatory. LineString is used to add noise barriers</li>' +
                        '<li><b> HEIGHT </b>: Optional, the height of the building above the ground (mandatory if geometry is 2D, ignored if geometry is 3D) (FLOAT)</li>' +
                        '<li><b> G </b>: Optional, Wall absorption value if g is [0, 1] or wall surface impedance' +
                        ' ([N.s.m-4] static air flow resistivity of material) if G is [20, 20000]' +
                        ' (default is 0.1 if the column G does not exists) (FLOAT)</li></ul>',
                type       : String.class
        ],
        tableSources            : [
                name       : 'Sources geometry table name',
                title      : 'Sources geometry table name',
                description: 'Name of the Sources table (if only geometry is specified) </br> </br>' +
                        'The table must contain (* mandatory): </br> <ul>' +
                        '<li> <b> PK *</b> : an identifier. It shall be a primary key (INTEGER, PRIMARY KEY) </li> ' +
                        '<li> <b> THE_GEOM *</b> : the 3D geometry of the sources (POINT, MULTIPOINT, LINESTRING, MULTILINESTRING). According to CNOSSOS-EU, you need to set a height of 0.05 m for a road traffic emission </li> ' +
                        '<li> <b> HZD63, HZD125, HZD250, HZD500, HZD1000, HZD2000, HZD4000, HZD8000 </b> : 8 columns giving the day emission sound level for each octave band (FLOAT) </li> ' +
                        '<li> <b> HZE </b> : 8 columns giving the evening emission sound level for each octave band (FLOAT) </li> ' +
                        '<li> <b> HZN </b> : 8 columns giving the night emission sound level for each octave band (FLOAT) </li> ' +
                        '<li> <b> YAW </b> : Source horizontal orientation in degrees. For points 0&#176; North, 90&#176; East. For lines 0&#176; line direction, 90&#176; right of the line direction.  (FLOAT) </li> ' +
                        '<li> <b> PITCH </b> : Source vertical orientation in degrees. 0&#176; front, 90&#176; top, -90&#176; bottom. (FLOAT) </li> ' +
                        '<li> <b> ROLL </b> : Source roll in degrees (FLOAT) </li> ' +
                        '<li> <b> DIR_ID </b> : identifier of the directivity sphere from tableSourceDirectivity parameter or train directivity if not provided -> OMNIDIRECTIONAL(0), ROLLING(1), TRACTIONA(2), TRACTIONB(3), AERODYNAMICA(4), AERODYNAMICB(5), BRIDGE(6) (INTEGER) </li> </ul> ' +
                        '&#128161; This table can be generated from the WPS Block "Road_Emission_from_Traffic"',
                type       : String.class
        ],
        tableSourcesEmission            : [
                name       : 'Sources emission table name',
                title      : 'Sources emission table name',
                description: 'Name of the Sources table (ex. SOURCES_EMISSION) </br> </br>' +
                        'The table must contain: </br> <ul>' +
                        '<li><b> IDSOURCE </b>* : an identifier. It shall be linked to the primary key of tableRoads (INTEGER)</li>' +
                        '<li><b> PERIOD </b>* : Time period, you will find this column on the output (VARCHAR)</li>' +
                        '<li> <b> HZ63, HZ125, HZ250, HZ500, HZ1000, HZ2000, HZ4000, HZ8000 </b> : Emission noise level in dB can be third-octave 50Hz to 10000Hz (FLOAT) </li> ',
                min        : 0, max: 1,
                type: String.class
        ],
        tableReceivers          : [
                name       : 'Receivers table name',
                title      : 'Receivers table name',
                description: 'Name of the Receivers table </br> </br>' +
                        'The table must contain: </br> <ul>' +
                        '<li> <b> PK </b> : an identifier. It shall be a primary key (INTEGER, PRIMARY KEY) </li> ' +
                        '<li> <b> THE_GEOM </b> : the 3D geometry of the sources (POINT, MULTIPOINT) </li> </ul>' +
                        '&#128161; This table can be generated from the WPS Blocks in the "Receivers" folder',
                type       : String.class
        ],
        tableDEM                : [
                name       : 'DEM table name',
                title      : 'DEM table name',
                description: 'Name of the Digital Elevation Model (DEM) table </br> </br>' +
                        'The table must contain: </br> <ul>' +
                        '<li> <b> THE_GEOM </b> : the 3D geometry of the sources (POINT, MULTIPOINT) </li> </ul>' +
                        '&#128161; This table can be generated from the WPS Block "Import_Asc_File"',
                min        : 0, max: 1,
                type: String.class
        ],
        tableGroundAbs          : [
                name       : 'Ground absorption table name',
                title      : 'Ground absorption table name',
                description: 'Name of the surface/ground acoustic absorption table </br> </br>' +
                        'The table must contain: </br> <ul>' +
                        '<li> <b> THE_GEOM </b>: the 2D geometry of the sources (POLYGON or MULTIPOLYGON) </li>' +
                        '<li> <b> G </b>: the acoustic absorption of a ground (FLOAT between 0 : very hard and 1 : very soft) </li> </ul> ',
                min        : 0, max: 1,
                type: String.class
        ],
        tableSourceDirectivity          : [
                name       : 'Source directivity table name',
                title      : 'Source directivity table name',
                description: 'Name of the emission directivity table </br> </br>' +
                        'If not specified the default is train directivity of CNOSSOS-EU</b> </br> </br>' +
                        'The table must contain the following columns: </br> <ul>' +
                        '<li> <b> DIR_ID </b>: identifier of the directivity sphere (INTEGER) </li> ' +
                        '<li> <b> THETA </b>: [-90;90] Vertical angle in degree. 0&#176; front 90&#176; top -90&#176; bottom (FLOAT) </li> ' +
                        '<li> <b> PHI </b>: [0;360] Horizontal angle in degree. 0&#176; front 90&#176; right (FLOAT) </li> ' +
                        '<li> <b> HZ63, HZ125, HZ250, HZ500, HZ1000, HZ2000, HZ4000, HZ8000 </b>: attenuation levels in dB for each octave or third octave (FLOAT) </li> </ul> ' ,
                min        : 0, max: 1,
                type: String.class
        ],
        tablePeriodAtmosphericSettings          : [
                name       : 'Atmospheric settings table name for each time period',
                title      : 'Atmospheric settings table name for each time period',
                description: 'Name of the Atmospheric settings table </br> </br>' +
                        'The table must contain the following columns: </br> <ul>' +
                        '<li> <b> PERIOD </b>: time period (VARCHAR PRIMARY KEY) </li> ' +
                        '<li> <b> WINDROSE </b>: probability of occurrences of favourable propagation conditions (ARRAY(16)) </li> ' +
                        '<li> <b> TEMPERATURE </b>: Temperature in celsius (FLOAT) </li> ' +
                        '<li> <b> PRESSURE </b>: air pressure in pascal (FLOAT) </li> ' +
                        '<li> <b> HUMIDITY </b>: air humidity in percentage (FLOAT) </li> ' +
                        '<li> <b> GDISC </b>: choose between accept G discontinuity or not (BOOLEAN) default true </li> ' +
                        '<li> <b> PRIME2520 </b>: choose to use prime values to compute eq. 2.5.20 (BOOLEAN) default false </li> ' +
                        '</ul>' ,
                min        : 0, max: 1,
                type: String.class
        ],
        paramWallAlpha          : [
                name       : 'wallAlpha',
                title      : 'Wall absorption coefficient',
                description: 'Wall absorption coefficient [0,1] (between ``0`` : "fully reflective" and ``1`` : "fully absorbent")',
                default    : 0.1,
                type: Double.class
        ],
        confReflOrder           : [
                name       : 'Order of reflexion',
                title      : 'Order of reflexion',
                description: 'Maximum number of reflections to be taken into account (INTEGER). </br> </br>' +
                        '&#x1F6A8; Adding 1 order of reflexion can significantly increase the processing time.',
                default    : 1,
                type: Integer.class
        ],
        confMaxSrcDist          : [
                name       : 'Maximum source-receiver distance',
                title      : 'Maximum source-receiver distance',
                description: 'Maximum distance between source and receiver (FLOAT, in meters). </br> </br>' +
                        '<img src="wps_images/acoustics_parameters_confMaxSrcDist.png" alt="Noise level from source" width="95%" align="center">',
                default    : 150,
                type: Double.class
        ],
        confMaxReflDist         : [
                name       : 'Maximum source-reflexion distance',
                title      : 'Maximum source-reflexion distance',
                description: 'Maximum search distance of walls / facades from the "Source-Receiver" segment, for the calculation of specular reflections (meters). </br> </br>' +
                        '<img src="wps_images/acoustics_parameters_confMaxReflDist.png" alt="Noise level from source" width="95%" align="center">',
                default    : 50,
                type: Double.class
        ],
        confMinWallReflDist: [
                name       : 'Ignore close reflections',
                title      : 'Ignore close reflections',
                description: 'Optional maximum receiver-to-wall distance (meters) below which reflection cut profiles are ignored. With regard to the population’s exposure to noise, it is recommended that the contribution due to reflection off the façade wall of the building where the resident lives should be disregarded. If you have placed the receivers 0.1 m from the façades, you can set this parameter to 0.2 m. This offset is set to ensure that the contribution from the nearby wall is ignored. ' +
                        'Use <b>0</b> to keep all reflections.',
                default: 0,
                type: Double.class
        ],
        confThreadNumber        : [
                name       : 'Thread number',
                title      : 'Thread number',
                description: 'Number of thread to use on the computer (INTEGER). </br> </br>' +
                        '&#128736; Default value: <b>0 = Automatic. Will check the number of cores and apply -1. (*e.g*: 8 cores = 7 cores will be used)</b>',
                default    : 0,
                type: Integer.class
        ],
        confDiffVertical        : [
                name       : 'Diffraction on vertical edges',
                title      : 'Diffraction on vertical edges',
                description: 'Compute or not the diffraction on vertical edges. Following Directive 2015/996, enable this option for rail and industrial sources only',
                default    : false,
                type: Boolean.class
        ],
        confDiffHorizontal      : [
                name       : 'Diffraction on horizontal edges',
                title      : 'Diffraction on horizontal edges',
                description: 'Compute or not the diffraction on horizontal edges',
                default    : false,
                type: Boolean.class
        ],
        confExportSourceId      : [
                name       : 'Keep source id',
                title      : 'Separate receiver level by source identifier',
                description: 'Keep source identifier in output in order to get noise contribution of each noise source. When only the source geometry is given, the attenuation between each pair of "source-receiver" points is specified (commonly referred to as the "attenuation matrix")',
                default    : false,
                type       : Boolean.class
        ],
        confHumidity            : [
                name       : 'Relative humidity',
                title      : 'Relative humidity',
                description: '&#127783; Humidity for noise propagation (%) [0,100]',
                default    : 70,
                type       : Double.class
        ],
        confTemperature         : [
                name       : 'Temperature',
                title      : 'Air temperature',
                description: '&#127777; Air temperature (°C)',
                default    : 15,
                type       : Double.class
        ],
        confFavourableOccurrencesDefault: [
                name       : 'Probability of occurrences',
                title      : 'Probability of occurrences',
                description: 'Comma-delimited string containing the probability ([0,1]) of occurrences of favourable propagation conditions. Follow the clockwise direction. The north slice is the last array index (n°16 in the schema below) not the first one. </br> </br>' +
                        '<img src="wps_images/acoustics_parameters_confFavorableOccurrences.png" alt="Noise level from source" width="95%" align="center">',
                default    : '0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5',
                type       : String.class
        ],
        confRaysName            : [
                name       : 'Export scene',
                title      : 'Export scene',
                description: 'You can provide a table name to export the propagation rays with the attenuation computation details into the specified table (ex:RAYS).' +
                        'You can also provide a folder path URI (ex: <code>file:///C:/Users/joe/My%20Documents/3D%20Scene/</code> or <code>file:/home/user/scene3d/</code>; you can paste the path in the browser address to convert it to an URI) to export the 3D scene (DEM, Buildings, Sources) for each sub-domains. The export format is KML and can be viewed into earth.google.com .' +
                        '&#128736; <b>If not provided nothing is exported</b>',
                min        : 0, max: 1,
                type: String.class
        ],
        confMaxError            : [
                name       : 'Max Error (dB)',
                title      : 'Max Error (dB)',
                description: 'Threshold for excluding negligible sound sources in calculations.' +
                        '<b>This parameter is ignored if no emission level is specified or if you set it to 0 dB. This parameter have a great impact on computation time.</b>',
                default    : 0.1,
                type       : Double.class
        ],
        frequencyFieldPrepend            : [
                name       : 'Frequency field name',
                title      : 'Frequency field name',
                description: 'Frequency field name prepend. Ex. for 1000 Hz frequency the default column name is HZ1000.',
                default    : 'HZ',
                type: String.class
        ],
        confLineSourceSpacingRatio: [
                name       : 'Line source spacing ratio',
                title      : 'Line source spacing ratio',
                description: 'Dictates the density of source points created from a line sound source. A higher value means more points and finer discretization : DistanceBetweenPoints = DistanceSourceToReceiver / LineSourceSpacingRatio (this parameter)',
                default    : 2.0,
                type       : Double.class
        ],
        configuration_name      : [
                name       : 'SSH Configuration Identifier',
                title      : 'SSH Configuration Identifier',
                description: 'Slurm configuration written through Write_HPC_Settings WPS Script',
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
                description: 'Number of parallel jobs for the computation on the Slurm server. Default value: <b>8</b>',
                min        : 0, max: 1,
                type       : Integer.class
        ],
        use_snapshot: [
                name       : 'Snapshot NoiseModelling container',
                title      : 'Use the snapshot version of NoiseModelling on the slurm HPC instead of the latest release',
                description: 'Use the snapshot version of NoiseModelling on the slurm HPC instead of the latest release',
                default    : false,
                type       : Boolean.class]
]

outputs = [
        result: [
                name       : 'Result output string',
                title      : 'Result output string',
                description: 'This type of result does not allow the blocks to be linked together.',
                type       : String.class
        ]
]

@Field
int POLL_SLURM_STATUS_TIME = 5000

@Field
static String NOISEMODELLING_URL_SNAPSHOT = "docker://ghcr.io/universite-gustave-eiffel/noisemodelling:main"

@Field
static String NOISEMODELLING_URL_RELEASE = "docker://ghcr.io/universite-gustave-eiffel/noisemodelling:sha-0e8a0b627be02d0c77a244393ed5265a296d6bf9"

@Field
static final Semaphore DOWNLOAD_SEMAPHORE = new Semaphore(Math.max(1, Integer.getInteger("covadis.slurm.maxParallelDownloads", 2)))


/**
 * Main run function
 * @param dataSource
 * @param inputs
 * @return
 */

@CompileStatic
def exec(DataSource dataSource, Map inputs, ProgressVisitor mainProgress) {
    ProgressVisitor progress = mainProgress.subProcess(3)
    boolean useSnapshot = inputs.containsKey("use_snapshot") && inputs.use_snapshot
    def noiseModellingDownloadURL = useSnapshot ? NOISEMODELLING_URL_SNAPSHOT : NOISEMODELLING_URL_RELEASE

    String jobIdentifier = Thread.currentThread().name
    // Create a logger with the thread name as it contains the Job identifier
    def logger = LoggerFactory.getLogger(jobIdentifier)
    File exportDir
    SlurmConfig slurmConfig
    try (Connection connection = dataSource.connection) {
        Sql sql = Sql.newInstance(connection)
        def res = sql.firstRow("SELECT * FROM SLURM_CONFIGURATION WHERE configuration_name = ?", inputs.configuration_name)
        slurmConfig = new SlurmConfig(host: res.host,
                port: res.port as Integer,
                sshKeyArmoredString: res.private_key,
                sshKeyPassword: inputs.key_password,
                user: res.user_name,
                maxTasksPerJobs: inputs.getOrDefault("slurm_task_count", 8) as Integer,
                serverKey: res.ssl_key,
                serverKeyType: res.ssh_key_type,
                sbatchScriptHeader: res.sbatch_script_header)
    }
    exportDir = exportDatabase(dataSource, inputs)

    logger.info("Connecting to slurm server {}@{}:{} with ssh key authentication", slurmConfig.user, slurmConfig.host, slurmConfig.port)
    try(SlurmSession slurmSession = new SlurmSession(slurmConfig, logger)) {
        slurmSession.connect()
        def scpClient = ScpClientCreator.instance().createScpClient(slurmSession.getSession())

        setupNoiseModelling(slurmSession, noiseModellingDownloadURL, !useSnapshot)

        slurmConfig.serverWorkspaceFolder = createRemoteWorkspace(slurmSession, jobIdentifier)

        Map<String, Long> bytesReadInFiles = new HashMap<>()
        Path temporaryDataDir = null
        boolean slurmJobFinished = false
        try {
            logger.info("Export database..")
            uploadFile(scpClient, new File(exportDir, "h2database.sql.gz"), slurmConfig.serverWorkspaceFolder + "/h2database.sql.gz")

            def bashCode = generateSlurmBashScript(inputs, slurmConfig.serverWorkspaceFolder, slurmConfig.sbatchScriptHeader)

            // upload bash script
            logger.info("Upload slurm bash script")
            createRemoteFile(bashCode, scpClient, "${slurmConfig.serverWorkspaceFolder}/noisemodelling_batch.sh")
            // upload groovy script
            logger.info("Upload slurm main groovy script")
            createRemoteFile(getClass().classLoader.getResource("scripts/Slurm/Main_Remote_Script.groovy").text, scpClient, "${slurmConfig.serverWorkspaceFolder}/Main_Remote_Script.groovy")
            String command = "cd ${slurmConfig.serverWorkspaceFolder} && sbatch --array=1-${slurmConfig.maxTasksPerJobs} noisemodelling_batch.sh"
            logger.info("Main groovy script uploaded, run command:\n$command")
            // Fetch the job id from the output of the sbatch command
            def responses = slurmSession.runCommand(command, true)
            if(responses.isEmpty()) {
                throw new IllegalStateException("No response received from slurm session")
            }
            def response = responses.first()
            Matcher matcher = (response =~ /Submitted batch job (\d+)/)
            if (matcher) {
                slurmConfig.jobId = Integer.parseInt(matcher.group(1) as String)
                // [index of match][index of capture group]
            } else {
                throw new IllegalStateException("No job ID found from the slurm session")
            }
            logger.info("Slurm job submitted with id {}", slurmConfig.jobId)
            // Wait some time before fetching logs
            Thread.sleep(1000)

            ProgressVisitor tasksProgress = progress.subProcess(slurmConfig.maxTasksPerJobs)
            Map<Integer, SlurmJobStatus> jobStatusMap = new HashMap<>()
            while (true) {
                if (progress.isCanceled()) {
                    // User cancel the computation, cancel the job on the remote slurm cluster
                    slurmSession.runCommand(String.format("scancel %d", slurmConfig.jobId), true)
                    throw new CancellationException("The job has been canceled as requested by the user")
                }
                long lastPullTime = System.currentTimeMillis()
                // Log task outputs
                SlurmUtilities.logSlurmJobs(slurmSession, slurmConfig.serverWorkspaceFolder, bytesReadInFiles)

                // Check status of jobs on cluster side
                if (slurmSession.updateSlurmJobProgression(tasksProgress, jobStatusMap)) {
                    // All tasks done or the main task failed
                    break
                }

                Thread.sleep(Math.max(1000, POLL_SLURM_STATUS_TIME - (System.currentTimeMillis() - lastPullTime)))
            }
            slurmJobFinished = true
            // All the tasks are completed download results in a temporary directory
            List<String> output = slurmSession.runCommand(String.format("find %s/RECEIVERS_LEVEL_*.sql.gz -type f -printf \"%%s,%%f\\n\"",
                    slurmConfig.serverWorkspaceFolder), false)
            List<FileAttributes> files = SlurmUtilities.parseLSCommand(output)
            List<String> remoteFiles = new ArrayList<>()
            for (FileAttributes file : files) {
                remoteFiles.add(new File(slurmConfig.serverWorkspaceFolder, file.fileName).getPath())
            }
            boolean downloadSlotAcquired = false
            try {
                logger.info("Waiting for an available download slot..")
                DOWNLOAD_SEMAPHORE.acquire()
                downloadSlotAcquired = true
                temporaryDataDir = Files.createTempDirectory(getDateString())
                logger.info("Download remote sql files..")
                downloadFiles(scpClient, remoteFiles.toArray(new String[0]), temporaryDataDir, progress)
                // merge sql files
                List<String> filesToImport = new ArrayList<>()
                for (FileAttributes file : files) {
                    filesToImport.add(new File(temporaryDataDir.toFile(), file.fileName).getPath())
                }
                // Transfer results into a single table
                try (Connection connection = dataSource.connection) {
                    // Drop current output table if it already exists
                    connection.createStatement().execute("DROP TABLE IF EXISTS ${NoiseMapDatabaseParameters.DEFAULT_RECEIVERS_LEVEL_TABLE_NAME}")
                    // Import the first file as usual
                    logger.info("Load SQL file")
                    FileUtilities.runSqlDump(filesToImport, connection, progress, true, logger, new ReceiversQueryFilter())
                    // Create the primary key
                    connection.createStatement().execute("ALTER TABLE ${NoiseMapDatabaseParameters.DEFAULT_RECEIVERS_LEVEL_TABLE_NAME} ADD PRIMARY KEY(IDRECEIVER, PERIOD);")
                }
            } finally {
                if (downloadSlotAcquired) {
                    DOWNLOAD_SEMAPHORE.release()
                }
            }
            // remove remote slurm working folder
            // some safe conditions before running this command
            if(slurmConfig.serverWorkspaceFolder && slurmConfig.serverWorkspaceFolder.trim().length() > 4) {
                slurmSession.runCommand(String.format("rm -rfv %s", slurmConfig.serverWorkspaceFolder), true)
            }
        } catch (Exception ex) {
            if (!slurmJobFinished && slurmConfig.jobId > 0) {
                try {
                    logger.warn("Cancelling remote slurm job {}", slurmConfig.jobId)
                    slurmSession.runCommand(String.format("scancel %d", slurmConfig.jobId), true)
                } catch (Exception cancelEx) {
                    logger.warn("Unable to cancel remote slurm job {}", slurmConfig.jobId, cancelEx)
                }
            }
            throw ex
        } finally {
            try {
                SlurmUtilities.logSlurmJobs(slurmSession, slurmConfig.serverWorkspaceFolder, bytesReadInFiles)
            } catch (Exception e) {
                logger.warn("Unable to read remote log files", e)
            }
            exportDir.deleteDir()
            temporaryDataDir?.toFile()?.deleteDir()
        }
        return ["result": NoiseMapDatabaseParameters.DEFAULT_RECEIVERS_LEVEL_TABLE_NAME]
    }
}

/**
 * This batch script is executed for each Task, so database is copied and output data renamed using the task identifier
 * @param javaHome
 * @param noisemodellingPath
 * @param inputs
 * @param workspacePath
 * @return
 */
static String generateSlurmBashScript(Map inputs, String workspacePath, String sbatchScriptHeader) {

    // remove specific keys of this WPS process
    Map<String, Object> inputsCopy = new HashMap<>(inputs)
    inputsCopy.remove("key_password")
    inputsCopy.remove("configuration_name")


    // 1. Serialize Map to byte array
    def baos = new ByteArrayOutputStream()
    new ObjectOutputStream(baos).withCloseable { it.writeObject(inputsCopy) }
    byte[] bytes = baos.toByteArray()

    // 2. Encode to Base64 String
    String base64Encoded = bytes.encodeBase64().toString()

    def script = $/#!/bin/bash

$sbatchScriptHeader
module load singularity/singularity-3.9.5

# run with this command
# must be run in the same folder than the database
# sbatch --array=0-11 noisemodelling_batch.sh

echo "copy data to local node storage"
cp h2database.sql.gz /scratch/job."$$SLURM_JOB_ID"/ || exit 1
cp Main_Remote_Script.groovy /scratch/job."$$SLURM_JOB_ID"/ || exit 1

echo "Prepare NoiseModelling run"

cd /scratch/job."$$SLURM_JOB_ID"/ || exit 1

echo "Run main script.."
singularity exec --bind $workspacePath:/output --bind /scratch/job."$$SLURM_JOB_ID":/data ~/noisemodelling.sif /srv/noisemodelling/bin/ScriptRunner -w /data -s /data/Main_Remote_Script.groovy -taskId "$$SLURM_ARRAY_TASK_ID" --minTaskId "$$SLURM_ARRAY_TASK_MIN" --maxTaskId "$$SLURM_ARRAY_TASK_MAX" --encodedNoiseLevelFromSourceInputs "$base64Encoded" --outputFolder /output/ --databaseDumpFile /data/h2database.sql.gz || exit 1
/$
    return script
}

/**
 * Parse the output of the Skopeo {@code inspect} command (executed inside a Singularity container) and extract
 * the remote Git SHA (last tag starting with {@code sha-}) and the image digest.
 * <p>
 * The raw command output may contain unrelated lines (info logs, blob copying progress...) before the JSON document,
 * so only the JSON substring delimited by the first {@code {} and the last {@code }} is parsed.
 * <p>
 * Returns a map with the keys {@code sha} and {@code digest}, both possibly {@code null} when the output cannot be
 * parsed (for example when no commit tag is available or no JSON object is present).
 *
 * @param shaOutput the lines of the Skopeo inspect command output
 * @return a map with keys {@code sha} and {@code digest}
 */
static Map<String, String> parseSkopeoInspectOutput(List<String> shaOutput) {
    if (shaOutput == null || shaOutput.isEmpty()) {
        return [sha: null, digest: null]
    }
    String jsonText = shaOutput.join('\n')
    // The Skopeo inspect JSON document starts with a '{' on its own line. Log lines (e.g. "rootless{usr/bin/...}")
    // may also contain '{' and '}', so do not use indexOf("{") which would match those log lines.
    int start = -1
    Matcher matcher = Pattern.compile("(?m)^\\s*\\{").matcher(jsonText)
    if (matcher.find()) {
        start = matcher.start()
    }
    int end = jsonText.lastIndexOf("}")
    if (start < 0 || end < 0 || end < start) {
        return [sha: null, digest: null]
    }
    String remoteSha = null
    String digest = null
    try {
        def json = new JsonSlurper().parseText(jsonText.substring(start, end + 1))
        // Get the last tag that starts with 'sha-'
        List repoTags = json.RepoTags as List
        if (repoTags != null && !repoTags.isEmpty()) {
            def commitTag = repoTags.last()
            remoteSha = commitTag?.replace("sha-", "")
        }
        digest = json.Digest
    } catch (Exception e) {
        LoggerFactory.getLogger(Thread.currentThread().name)
                .error("Failed to parse Skopeo JSON output: {}", e.message)
    }
    return [sha: remoteSha, digest: digest]
}

private static void setupNoiseModelling(SlurmSession slurmSession, String nmUrl, boolean forceVersion) {
    def logger = LoggerFactory.getLogger(Thread.currentThread().name)

    if(!forceVersion) {
        // Do not use the version specified in the nmUrl, use the last published version on the docker image repository
        // 1. Get the Remote SHA (Git commit hash) using Skopeo running inside a Singularity container
        String skopeoUrl = nmUrl.startsWith("docker://") ? nmUrl : "docker://$nmUrl"
        def skopeoCmd = "module load singularity/singularity-3.9.5 && singularity run docker://quay.io/skopeo/stable:latest inspect $skopeoUrl"

        def shaOutput = slurmSession.runCommand(skopeoCmd, false)

        Map<String, String> parsedSha = parseSkopeoInspectOutput(shaOutput)
        String remoteSha = parsedSha.get("sha")
        String digest = parsedSha.get("digest")

        if (remoteSha) {
            logger.info("Targeting NoiseModelling Image $digest Git SHA: $remoteSha")
            // Update nmUrl to reference the specific commit tag to bypass singularity cache (compare the tag only) and ensure latest version
            // Expected format: docker://ghcr.io/owner/image:sha-abcdef...
            // Strip the tag from the last colon (e.g. docker://ghcr.io/owner/image:tag -> docker://ghcr.io/owner/image)
            String baseUrl = nmUrl.substring(0, nmUrl.lastIndexOf(":"))
            nmUrl = "${baseUrl}:sha-${remoteSha}"
        } else {
            logger.info("Could not extract SHA digest via Skopeo container.")
        }
    }

    // 2. Perform the pull
    slurmSession.runCommand("module load singularity/singularity-3.9.5 && singularity pull --force ~/noisemodelling.sif $nmUrl", true)

    if (!isRemoteFileExists(slurmSession, "~/noisemodelling.sif")) {
        throw new IllegalStateException("NoiseModelling image not found after pulling it")
    }

    // Print the noisemodelling version
    slurmSession.runCommand("module load singularity/singularity-3.9.5 && singularity exec ~/noisemodelling.sif /srv/noisemodelling/bin/ScriptRunner -v", true)

}

private static File exportDatabase(DataSource dataSource, Map inputs) {
    Logger logger = LoggerFactory.getLogger(Thread.currentThread().getName())
    def exportDir = Files.createTempDirectory(getDateString()).toFile()

    // Collect the tables required by this process from the input parameters
    List<String> tables = new ArrayList<>()
    for (String key : ["tableBuilding", "tableSources", "tableSourcesEmission", "tableReceivers",
                       "tableDEM", "tableGroundAbs", "tableSourceDirectivity",
                       "tablePeriodAtmosphericSettings"]) {
        Object tableName = inputs.get(key)
        if (tableName != null && !(tableName as String).isEmpty()) {
            tables.add(tableName as String)
        }
    }
    File sqlFile = new File(exportDir, "h2database.sql.gz")
    try (Connection connection = dataSource.getConnection();
         OutputStream os = new GZIPOutputStream(new FileOutputStream(sqlFile));
         Writer writer = new OutputStreamWriter(os, StandardCharsets.UTF_8)) {
        for (String tableName : tables) {
            logger.info("Export table {} to SQL script", tableName)
            try (Statement stmt = connection.createStatement();
                 ResultSet resultSet = stmt.executeQuery("SELECT * FROM " + tableName)) {
                ScriptUtilities.writeResultSetAsSql(connection, resultSet, tableName, writer, DBTypes.H2GIS, true)
            }
        }
    }
    return exportDir
}

private static String createRemoteWorkspace(SlurmSession slurmSession, String jobIdentifier) {
    def remoteWorkspace = "~/workspace/${getDateString()}_${jobIdentifier}"
    String command = "mkdir -p -v ${remoteWorkspace}"
    slurmSession.getLogger().info("Run command {}", command)
    slurmSession.runCommand(command, true)
    return remoteWorkspace
}

@CompileStatic
static void uploadFile(ScpClient scpClient, File localFile, String remotePath) {
    scpClient.upload(localFile.absolutePath, remotePath)
}

@CompileStatic
static void downloadFiles(ScpClient scpClient, String[] remote, Path local, ProgressVisitor progress) {
    ProgressVisitor subProgress = progress.subProcess(remote.length)
    for(String remoteFile : remote) {
        scpClient.download(remoteFile, local)
        subProgress.endStep()
    }
}

@CompileStatic
static void createRemoteFile(String fileContent, ScpClient scpClient, String remoteFileName) {    // 1. Convert to bytes using a fixed Charset
    byte[] data = fileContent.getBytes(StandardCharsets.UTF_8)

    // 2. Use the length of the BYTE array, not the string length
    long length = (long) data.length

    long now = System.currentTimeMillis()
    def timestamp = new ScpTimestampCommandDetails(
            FileTime.fromMillis(now),
            FileTime.fromMillis(now)
    )

    // 3. Use a fresh stream for the upload
    new ByteArrayInputStream(data).withCloseable { is ->
        scpClient.upload(
                is,
                remoteFileName,
                length, // Byte length
                PosixFilePermissions.fromString("rwxr-x---"),
                timestamp
        )
    }
}

private static boolean isRemoteFileExists(SlurmSession slurmSession, String folder) {
    String command = "[ -f $folder ] && echo \"Exists\" || echo \"Not found\""
    slurmSession.getLogger().info("Run command {}", command)
    slurmSession.runCommand(command, true, new AtomicLong()).first() == "Exists"
}

private static String getDateString() {
    def now = LocalDateTime.now()
    "${now.year}_${now.monthValue}_${now.dayOfMonth}.${now.hour}.${now.toEpochSecond(ZoneOffset.UTC)}"
}

@CompileStatic
class ReceiversQueryFilter implements FileUtilities.QueryFilter {
    boolean createTableAlreadyDone = false

    @Override
    boolean accept(String statement) {
        if(statement.startsWith("CREATE CACHED TABLE") && !createTableAlreadyDone) {
            createTableAlreadyDone = true
            return true
        }
        return statement.startsWith("INSERT INTO")
    }
}
