package org.noise_planet.covadis.scripts.CBS

import groovy.sql.Sql
import groovy.transform.Field
import org.h2gis.api.ProgressVisitor
import org.h2gis.utilities.JDBCUtilities
import org.noise_planet.covadis.webserver.database.PostGISUtilities
import org.noise_planet.noisemodelling.scripts.Database_Manager.Execute_Query
import org.slf4j.Logger
import org.slf4j.LoggerFactory

import javax.sql.DataSource
import java.sql.Connection

title = 'Aggregate exposure indicators over a list of UUEID'
description = 'Build the exposure tables (per noise class and global indicators) from ' +
        'facade_expo_<projection> for a provided list of UUEID. CPI is not computed ' +
        'here: it only makes sense at the department level.'

inputs = [
        projectionName : [
                name         : "Projection name",
                title        : "Projection name",
                description  : "Projection name",
                allowedValues: ["hexa", "guad", "guya", "mart", "reun"],
                default      : "hexa",
                type         : String.class
        ],
        uueids         : [
                title      : "UUEID list",
                name       : "UUEID list",
                description: "UUEID list separated by comma, semicolon, space or newline.",
                type       : String.class
        ],
        batch_name     : [
                title      : "Batch name",
                name       : "Batch name",
                description: "Identifier of this aggregation in the output tables.",
                default    : "uueid_aggregation",
                type       : String.class
        ],
        output_table   : [
                title      : "Global output table",
                name       : "Global output table",
                description: "Remote PostGIS table (schema.table) for global indicators. " +
                        "Unqualified names are created in working_schema. " +
                        "Default: expo_global_custom",
                default    : "expo_global_custom",
                type       : String.class
        ],
        output_expo_table: [
                title      : "Exposure output table",
                name       : "Exposure output table",
                description: "Remote PostGIS table (schema.table) for per-class indicators. " +
                        "Unqualified names are created in working_schema. " +
                        "Default: expo_custom",
                default    : "expo_custom",
                type       : String.class
        ],
        working_schema : [
                title      : "Working schema",
                name       : "Working schema",
                description: "Default schema for unqualified output tables. " +
                        "Default: cbs_uge_output",
                default    : "cbs_uge_output",
                type       : String.class
        ]
]

outputs = [result: [name: 'Result output string', title: 'Result output string',
                    description: 'Aggregation result', type: String.class]]

@Field
static final int batchSize = 100

private static void runSql(Connection connection, String script, ProgressVisitor progress) {
    new Execute_Query().exec(connection, [sqlQueries: script, outputFormat: "json"], progress)
}

private static String qualifyTable(Object tableInput, String schema) {
    String table = (tableInput ?: "").toString().trim()
    return table.contains('.') ? table : "${schema}.${table}".toString()
}

def exec(Connection connection, Map input, ProgressVisitor progress) {
    Logger logger = LoggerFactory.getLogger(this.class)
    Sql h2sql = new Sql(connection)

    if (!JDBCUtilities.tableExists(connection, "POSTGIS_CONFIGURATION")) {
        throw new RuntimeException("The table POSTGIS_CONFIGURATION does not exist. " +
                "Please run the Write_PostGIS_Settings process first.")
    }
    def postgisConfig = h2sql.firstRow("SELECT * FROM POSTGIS_CONFIGURATION")

    String projectionName = (input.projectionName ?: "hexa") as String
    List<String> uueidList = (input.uueids ?: "").toString()
            .split(/[\s,;]+/)
            .collect { it.trim() }
            .findAll { !it.isEmpty() }
            .unique()
    if (uueidList.isEmpty()) {
        throw new IllegalArgumentException("The UUEID list is empty")
    }
    if (uueidList.any { !(it ==~ /^[A-Za-z0-9_]+$/) }) {
        throw new IllegalArgumentException("Invalid UUEID in the list")
    }

    String batchName = (input.batch_name ?: "uueid_aggregation").toString().trim()
    if (batchName.isEmpty()) {
        batchName = "uueid_aggregation"
    }
    if (!(batchName ==~ /^[A-Za-z0-9_.-]+$/)) {
        throw new IllegalArgumentException("Invalid batch name: ${batchName}")
    }
    String uueidsSql = uueidList.join(',')

    String workingSchema = (input.working_schema ?: "cbs_uge_output").toString().trim()
    if (!(workingSchema ==~ /^[A-Za-z_][A-Za-z0-9_]*$/)) {
        throw new IllegalArgumentException("Invalid working schema: ${workingSchema}")
    }

    String outputTable = qualifyTable(input.output_table ?: "expo_global_custom", workingSchema)
    String outputExpoTable = qualifyTable(input.output_expo_table ?: "expo_custom", workingSchema)
    for (String tableName : [outputTable, outputExpoTable]) {
        if (!(tableName ==~ /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$/)) {
            throw new IllegalArgumentException("Invalid output table name: ${tableName}")
        }
    }

    try (DataSource dataSource = PostGISUtilities.createPostgisDataSource(
            postgisConfig['user_name'] as String,
            postgisConfig['password'] as String,
            postgisConfig['port'].toString(),
            postgisConfig['database_name'] as String,
            postgisConfig['host'] as String);
         Connection pgConnection = dataSource.getConnection()) {

        pgConnection.setAutoCommit(true)
        Sql sql = new Sql(pgConnection)
        logger.info("Aggregating exposure for {} UUEID, projection {}", uueidList.size(), projectionName)

        // Default schema for unqualified permanent objects/output tables.
        // Working TEMP tables are created in pg_temp.
        runSql(pgConnection, "SET search_path TO ${workingSchema}, public;".toString(), progress)

        // Input UUEID list
        runSql(pgConnection, """
            DROP TABLE IF EXISTS uueid_input;
            CREATE TEMP TABLE uueid_input(uueid text PRIMARY KEY);
        """.toString(), progress)
        sql.withBatch(batchSize, "INSERT INTO uueid_input(uueid) VALUES (?)") { ps ->
            uueidList.each { ps.addBatch(it) }
        }

        // Facade receivers of the selected UUEID
        runSql(pgConnection, """
            DROP TABLE IF EXISTS uueid_filtered;
            CREATE TEMP TABLE uueid_filtered AS
            SELECT f.the_geom, f.idbat, f.uueid, f.lden, f.ln
            FROM cbs_uge_output.facade_expo_${projectionName} f
            JOIN uueid_input u ON u.uueid = f.uueid
            WHERE f.idbat IS NOT NULL;
            CREATE INDEX ON uueid_filtered(idbat);
        """.toString(), progress)

        // Building attributes for the selected buildings.
        // The department is the one containing the building centroid.
        runSql(pgConnection, """
            DROP TABLE IF EXISTS uueid_building_attrs;
            CREATE TEMP TABLE uueid_building_attrs AS
            SELECT b.idbat,
                   COALESCE(MAX(pop.pop_bat), 0)::double precision AS pop,
                   COALESCE(MAX(b.nb_logts_c), 0)::integer          AS nb_logts_c,
                   MAX(bs.erps_nature)                              AS erps_nature,
                   COALESCE(MAX(dep.insee_dep), 'UNKNOWN')          AS insee_dep
            FROM cbs_uge_input.c_batiment_s_${projectionName} b
            JOIN (SELECT DISTINCT idbat FROM uueid_filtered) si
              ON si.idbat = b.idbat
            LEFT JOIN cbs_uge_input.c_population_${projectionName} pop
                   ON pop.idbat = b.idbat
            LEFT JOIN cbs_uge_input.c_correspond_batiment_batimentsensible_${projectionName} s
                   ON s.idbat = b.idbat
            LEFT JOIN cbs_uge_input.c_batimentsensible_${projectionName} bs
                   ON bs.iderps = s.iderps
            LEFT JOIN LATERAL (
                SELECT d.insee_dep
                FROM cbs_uge_input.nm_departement_2154 d
                WHERE ST_Intersects(ST_Centroid(b.geom3d), d.the_geom)
                ORDER BY d.insee_dep
                LIMIT 1
            ) dep ON true
            GROUP BY b.idbat;
            CREATE INDEX ON uueid_building_attrs(idbat);
        """.toString(), progress)

        // 1 dB exposure ranges, as used by the Java health indicators.
        runSql(pgConnection, """
            DROP TABLE IF EXISTS uueid_exposure_ranges;
            CREATE TEMP TABLE uueid_exposure_ranges AS
            WITH filtered AS (
                SELECT f.the_geom,
                       f.idbat,
                       f.uueid,
                       f.lden,
                       f.ln
                FROM uueid_filtered f
                JOIN uueid_building_attrs ba
                  ON ba.idbat = f.idbat
            ),
            per_uueid AS (
                SELECT f.uueid,
                       ST_Force2D(f.the_geom) AS the_geom,
                       f.idbat,
                       MAX(f.lden) AS lden,
                       MAX(f.ln)   AS ln,
                       COUNT(*)    AS multiplicity
                FROM filtered f
                GROUP BY f.uueid, ST_Force2D(f.the_geom), f.idbat
            ),
            receiver_levels AS (
                SELECT p.the_geom,
                       p.idbat,
                       10.0 * ln(SUM(power(10.0, p.lden::double precision / 10.0))) / ln(10.0) AS lden,
                       10.0 * ln(SUM(power(10.0, p.ln::double precision   / 10.0))) / ln(10.0) AS ln,
                       MAX(p.multiplicity) AS multiplicity
                FROM per_uueid p
                GROUP BY p.the_geom, p.idbat
            ),
            receiver_expanded AS (
                SELECT r.the_geom,
                       r.idbat,
                       r.lden,
                       r.ln,
                       gs.copy_id
                FROM receiver_levels r
                CROSS JOIN LATERAL generate_series(1, r.multiplicity) AS gs(copy_id)
            ),
            receiver_ranked AS (
                SELECT rl.the_geom,
                       rl.idbat,
                       rl.lden,
                       rl.ln,
                       CASE WHEN rl.n > 1
                            THEN (rl.rn_lden - 1)::double precision / (rl.n - 1)
                            ELSE 0.0
                       END AS rank_lden,
                       CASE WHEN rl.n > 1
                            THEN (rl.rn_ln - 1)::double precision / (rl.n - 1)
                            ELSE 0.0
                       END AS rank_ln
                FROM (
                    SELECT r.the_geom,
                           r.idbat,
                           r.lden,
                           r.ln,
                           r.copy_id,
                           COUNT(*) OVER (PARTITION BY r.idbat) AS n,
                           ROW_NUMBER() OVER (
                               PARTITION BY r.idbat
                               ORDER BY r.lden DESC NULLS LAST,
                                        ST_X(r.the_geom), ST_Y(r.the_geom), r.copy_id
                           ) AS rn_lden,
                           ROW_NUMBER() OVER (
                               PARTITION BY r.idbat
                               ORDER BY r.ln DESC NULLS LAST,
                                        ST_X(r.the_geom), ST_Y(r.the_geom), r.copy_id
                           ) AS rn_ln
                    FROM receiver_expanded r
                ) rl
            ),
            building_stats AS (
                SELECT r.idbat,
                       MAX(r.lden) AS max_lden,
                       MAX(r.ln)   AS max_ln,
                       COUNT(*) FILTER (WHERE r.rank_lden <= 0.5) AS nb_top_lden,
                       COUNT(*) FILTER (WHERE r.rank_ln   <= 0.5) AS nb_top_ln
                FROM receiver_ranked r
                GROUP BY r.idbat
            ),
            ranges AS (
                SELECT 'LD'::text AS indicetype,
                       gs::double precision         AS noiselevel_start,
                       (gs + 1)::double precision   AS noiselevel_end,
                       (gs + 0.5)::double precision AS noiselevel_mid
                FROM generate_series(35, 74) AS gs
                UNION ALL
                SELECT 'LD', 75.0::double precision, 200.0::double precision, 75.5::double precision
                UNION ALL
                SELECT 'LN', gs::double precision, (gs + 1)::double precision, (gs + 0.5)::double precision
                FROM generate_series(30, 69) AS gs
                UNION ALL
                SELECT 'LN', 70.0::double precision, 200.0::double precision, 70.5::double precision
            ),
            dept_list AS (
                SELECT DISTINCT insee_dep FROM uueid_building_attrs
            ),
            ranges_dept AS (
                SELECT d.insee_dep,
                       r.indicetype,
                       r.noiselevel_start,
                       r.noiselevel_end,
                       r.noiselevel_mid
                FROM dept_list d
                CROSS JOIN ranges r
            ),
            individual_exposure AS (
                SELECT 'LD'::text AS indicetype,
                       ba.insee_dep,
                       rg.noiselevel_start,
                       SUM(CASE WHEN ba.erps_nature IS NULL THEN ba.pop ELSE 0.0 END) AS people,
                       COUNT(*) FILTER (WHERE ba.pop > 0)                         AS dwellings,
                       COUNT(*) FILTER (WHERE ba.erps_nature = 'santé et social')  AS hospitals,
                       COUNT(*) FILTER (WHERE ba.erps_nature = 'Enseignement')     AS schools
                FROM building_stats bs
                JOIN uueid_building_attrs ba ON ba.idbat = bs.idbat
                JOIN ranges rg ON rg.indicetype = 'LD'
                              AND bs.max_lden >= rg.noiselevel_start
                              AND bs.max_lden <  rg.noiselevel_end
                WHERE ba.erps_nature IS NOT NULL OR ba.nb_logts_c = 1
                GROUP BY ba.insee_dep, rg.noiselevel_start

                UNION ALL

                SELECT 'LN',
                       ba.insee_dep,
                       rg.noiselevel_start,
                       SUM(CASE WHEN ba.erps_nature IS NULL THEN ba.pop ELSE 0.0 END),
                       COUNT(*) FILTER (WHERE ba.pop > 0),
                       COUNT(*) FILTER (WHERE ba.erps_nature = 'santé et social'),
                       COUNT(*) FILTER (WHERE ba.erps_nature = 'Enseignement')
                FROM building_stats bs
                JOIN uueid_building_attrs ba ON ba.idbat = bs.idbat
                JOIN ranges rg ON rg.indicetype = 'LN'
                              AND bs.max_ln >= rg.noiselevel_start
                              AND bs.max_ln <  rg.noiselevel_end
                WHERE ba.erps_nature IS NOT NULL OR ba.nb_logts_c = 1
                GROUP BY ba.insee_dep, rg.noiselevel_start
            ),
            collective_ld AS (
                SELECT 'LD'::text AS indicetype,
                       ba.insee_dep,
                       rg.noiselevel_start,
                       SUM(ba.pop / NULLIF(bs.nb_top_lden, 0))::double precision AS people,
                       SUM(ba.nb_logts_c::double precision / NULLIF(bs.nb_top_lden, 0)) AS dwellings
                FROM receiver_ranked r
                JOIN building_stats bs ON bs.idbat = r.idbat
                JOIN uueid_building_attrs ba ON ba.idbat = r.idbat
                JOIN ranges rg ON rg.indicetype = 'LD'
                              AND r.lden >= rg.noiselevel_start
                              AND r.lden <  rg.noiselevel_end
                WHERE ba.nb_logts_c > 1
                  AND ba.pop > 0
                  AND r.rank_lden <= 0.5
                GROUP BY ba.insee_dep, rg.noiselevel_start
            ),
            collective_ln AS (
                SELECT 'LN'::text AS indicetype,
                       ba.insee_dep,
                       rg.noiselevel_start,
                       SUM(ba.pop / NULLIF(bs.nb_top_ln, 0))::double precision AS people,
                       SUM(ba.nb_logts_c::double precision / NULLIF(bs.nb_top_ln, 0)) AS dwellings
                FROM receiver_ranked r
                JOIN building_stats bs ON bs.idbat = r.idbat
                JOIN uueid_building_attrs ba ON ba.idbat = r.idbat
                JOIN ranges rg ON rg.indicetype = 'LN'
                              AND r.ln >= rg.noiselevel_start
                              AND r.ln <  rg.noiselevel_end
                WHERE ba.nb_logts_c > 1
                  AND ba.pop > 0
                  AND r.rank_ln <= 0.5
                GROUP BY ba.insee_dep, rg.noiselevel_start
            ),
            collective_exposure AS (
                SELECT * FROM collective_ld
                UNION ALL
                SELECT * FROM collective_ln
            ),
            exposure_ranges AS (
                SELECT rg.insee_dep,
                       rg.indicetype,
                       rg.noiselevel_start,
                       rg.noiselevel_end,
                       rg.noiselevel_mid,
                       COALESCE(i.people, 0.0)    + COALESCE(c.people, 0.0)    AS people,
                       COALESCE(i.dwellings, 0.0) + COALESCE(c.dwellings, 0.0) AS dwellings,
                       COALESCE(i.hospitals, 0)                                AS hospitals,
                       COALESCE(i.schools, 0)                                  AS schools
                FROM ranges_dept rg
                LEFT JOIN individual_exposure i
                       ON i.insee_dep = rg.insee_dep
                      AND i.indicetype = rg.indicetype
                      AND i.noiselevel_start = rg.noiselevel_start
                LEFT JOIN collective_exposure c
                       ON c.insee_dep = rg.insee_dep
                      AND c.indicetype = rg.indicetype
                      AND c.noiselevel_start = rg.noiselevel_start
            )
            SELECT er.insee_dep,
                   er.indicetype,
                   er.noiselevel_start,
                   er.noiselevel_end,
                   er.noiselevel_mid,
                   er.people,
                   er.dwellings,
                   er.hospitals,
                   er.schools,
                   CASE WHEN er.indicetype = 'LD'
                        THEN er.people * (78.9270 - 3.1162 * er.noiselevel_mid
                                        + 0.0342 * er.noiselevel_mid * er.noiselevel_mid) / 100.0
                        ELSE 0.0 END AS ha,
                   CASE WHEN er.indicetype = 'LN'
                        THEN er.people * (19.4312 - 0.9336 * er.noiselevel_mid
                                        + 0.0126 * er.noiselevel_mid * er.noiselevel_mid) / 100.0
                        ELSE 0.0 END AS hsd
            FROM exposure_ranges er;
        """.toString(), progress)

        // Per-department aggregation. CPI is intentionally not computed here.
        runSql(pgConnection, """
            DROP TABLE IF EXISTS uueid_department_agg;
            CREATE TEMP TABLE uueid_department_agg AS
            WITH department_terms AS (
                SELECT insee_dep,
                       SUM(ha)  AS ha,
                       SUM(hsd) AS hsd
                FROM uueid_exposure_ranges
                GROUP BY insee_dep
            ),
            department_pop AS (
                SELECT insee_dep,
                       SUM(pop) AS total_pop
                FROM uueid_building_attrs
                GROUP BY insee_dep
            )
            SELECT dt.insee_dep,
                   dt.ha,
                   dt.hsd,
                   dp.total_pop
            FROM department_terms dt
            JOIN department_pop dp USING (insee_dep);
        """.toString(), progress)

        // Per-class and global outputs.
        runSql(pgConnection, """
            CREATE TABLE IF NOT EXISTS ${outputExpoTable} (
                pk text PRIMARY KEY,
                batch_name text,
                insee_dep text,
                uueids text,
                noiselevel text,
                people integer,
                dwellings integer,
                hospitals integer,
                schools integer,
                ha double precision,
                hsd double precision,
                area double precision,
                indicetype text
            );
            DELETE FROM ${outputExpoTable} WHERE batch_name = '${batchName}';
            INSERT INTO ${outputExpoTable}
                (pk, batch_name, insee_dep, uueids, noiselevel, people, dwellings,
                 hospitals, schools, ha, hsd, area, indicetype)
            WITH ranges5 AS (
                SELECT 'LD'::text AS indicetype,
                       gs::double precision          AS noiselevel_start,
                       (gs + 5)::double precision    AS noiselevel_end,
                       (gs + 2.5)::double precision  AS noiselevel_mid,
                       CASE gs
                           WHEN 35 THEN 'Lden3539'
                           WHEN 40 THEN 'Lden4044'
                           WHEN 45 THEN 'Lden4549'
                           WHEN 50 THEN 'Lden5054'
                           WHEN 55 THEN 'Lden5559'
                           WHEN 60 THEN 'Lden6064'
                           WHEN 65 THEN 'Lden6569'
                           WHEN 70 THEN 'Lden7074'
                       END AS noiselevel
                FROM generate_series(35, 70, 5) AS gs
                UNION ALL
                SELECT 'LD', 75.0::double precision, 200.0::double precision,
                       77.5::double precision, 'LdenGreaterThan75'
                UNION ALL
                SELECT 'LN',
                       gs::double precision,
                       (gs + 5)::double precision,
                       (gs + 2.5)::double precision,
                       CASE gs
                           WHEN 30 THEN 'Lnight3034'
                           WHEN 35 THEN 'Lnight3539'
                           WHEN 40 THEN 'Lnight4044'
                           WHEN 45 THEN 'Lnight4549'
                           WHEN 50 THEN 'Lnight5054'
                           WHEN 55 THEN 'Lnight5559'
                           WHEN 60 THEN 'Lnight6064'
                           WHEN 65 THEN 'Lnight6569'
                       END
                FROM generate_series(30, 65, 5) AS gs
                UNION ALL
                SELECT 'LN', 70.0::double precision, 200.0::double precision,
                       72.5::double precision, 'LnightGreaterThan70'
            )
            SELECT '${batchName}' || '_' ||
                   CASE WHEN GROUPING(er.insee_dep) = 1
                        THEN 'ALL'
                        ELSE MAX(er.insee_dep)
                   END || '_' || r.noiselevel,
                   '${batchName}',
                   CASE WHEN GROUPING(er.insee_dep) = 1
                        THEN 'ALL'
                        ELSE MAX(er.insee_dep)
                   END,
                   '${uueidsSql}',
                   r.noiselevel,
                   ROUND(SUM(er.people))::integer,
                   ROUND(SUM(er.dwellings))::integer,
                   SUM(er.hospitals)::integer,
                   SUM(er.schools)::integer,
                   SUM(er.ha),
                   SUM(er.hsd),
                   NULL::double precision,
                   r.indicetype
            FROM uueid_exposure_ranges er
            JOIN ranges5 r
              ON r.indicetype = er.indicetype
             AND er.noiselevel_mid >= r.noiselevel_start
             AND er.noiselevel_mid <  r.noiselevel_end
            GROUP BY GROUPING SETS (
                (er.insee_dep, r.indicetype, r.noiselevel, r.noiselevel_start, r.noiselevel_end),
                (r.indicetype, r.noiselevel, r.noiselevel_start, r.noiselevel_end)
            );
        """.toString(), progress)

        runSql(pgConnection, """
            CREATE TABLE IF NOT EXISTS ${outputTable} (
                pk text PRIMARY KEY,
                batch_name text,
                insee_dep text,
                uueids text,
                ha double precision,
                hsd double precision,
                total_pop double precision,
                created_at timestamp with time zone DEFAULT now()
            );
            DELETE FROM ${outputTable} WHERE batch_name = '${batchName}';
            INSERT INTO ${outputTable}
                (pk, batch_name, insee_dep, uueids, ha, hsd, total_pop)
            SELECT '${batchName}' || '_' || insee_dep,
                   '${batchName}',
                   insee_dep,
                   '${uueidsSql}',
                   ha,
                   hsd,
                   total_pop
            FROM uueid_department_agg;
            INSERT INTO ${outputTable}
                (pk, batch_name, insee_dep, uueids, ha, hsd, total_pop)
            SELECT '${batchName}' || '_ALL',
                   '${batchName}',
                   'ALL',
                   '${uueidsSql}',
                   SUM(ha),
                   SUM(hsd),
                   SUM(total_pop)
            FROM uueid_department_agg;
        """.toString(), progress)

        def totalRow = sql.firstRow("""
            SELECT ha, hsd, total_pop
            FROM ${outputTable}
            WHERE batch_name = ? AND insee_dep = 'ALL'
        """.toString(), [batchName])

        String result = "table=${outputTable}; expo_table=${outputExpoTable}; " +
                "batch_name=${batchName}; ha=${totalRow.ha}; " +
                "hsd=${totalRow.hsd}; total_pop=${totalRow.total_pop}"
        logger.info(result)
        return [result: result]
    }
}
