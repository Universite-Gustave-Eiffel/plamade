/*
 * NoiseModelling is a library capable of producing noise maps. It can be freely used either for research and education, as well as by experts in a professional use.
 *
 * NoiseModelling is distributed under GPL 3 license. You can read a copy of this License in the file LICENCE provided with this software.
 *
 * Official webpage : http://noise-planet.org/noisemodelling.html
 *  Contact: contact@noise-planet.org
 *
 */

WITH expected_uueids AS (
    -- UUEIDs attendus pour le routier
    SELECT DISTINCT uueid, 'R'::varchar AS typesource
    FROM cbs_uge_output.routier_trafic_hexa
    WHERE uueid IS NOT NULL

    UNION ALL

    -- UUEIDs attendus pour le ferroviaire
    SELECT DISTINCT uueid, 'F'::varchar AS typesource
    FROM cbs_uge_output.ferroviaire_troncon_hexa
    WHERE uueid IS NOT NULL
),
     computed_uueids AS (
         -- UUEIDs effectivement calculés dans cbs_hexa
         SELECT DISTINCT uueid, typesource
         FROM cbs_uge_output.cbs_hexa
         WHERE typesource IN ('R', 'F')
     ),
     stats AS (
         SELECT
             CASE
                 WHEN substring(e.uueid FROM 10 FOR 1) = '0' THEN substring(e.uueid FROM 11 FOR 2)
                 ELSE substring(e.uueid FROM 10 FOR 3)
                 END AS extracted_insee_dep,
             COUNT(*)       FILTER (WHERE e.typesource = 'R') AS routier_total,
             COUNT(c.uueid) FILTER (WHERE e.typesource = 'R') AS routier_completed,
             COUNT(*)       FILTER (WHERE e.typesource = 'F') AS ferro_total,
             COUNT(c.uueid) FILTER (WHERE e.typesource = 'F') AS ferro_completed,
             COUNT(*)       AS global_total,
             COUNT(c.uueid) AS global_completed
         FROM expected_uueids e
                  LEFT JOIN computed_uueids c
                            ON e.uueid = c.uueid
                                AND e.typesource = c.typesource
         GROUP BY 1
     )
SELECT
    d.the_geom,
    d.insee_dep,
    d.nom_dep,
    s.routier_total,
    s.routier_completed,
    ROUND((s.routier_completed::numeric / NULLIF(s.routier_total, 0)::numeric) * 100, 2) AS routier_pct,
    s.ferro_total,
    s.ferro_completed,
    coalesce(ROUND((s.ferro_completed::numeric / NULLIF(s.ferro_total, 0)::numeric) * 100, 2), 100) AS ferro_pct,
    s.global_total,
    s.global_completed,
    ROUND((s.global_completed::numeric / NULLIF(s.global_total, 0)::numeric) * 100, 2) AS global_pct
FROM cbs_uge_input.nm_departement_2154 d
         INNER JOIN stats s ON d.insee_dep = s.extracted_insee_dep
