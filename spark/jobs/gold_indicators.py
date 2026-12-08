# Calcule les indicateurs Gold a partir des tables Silver (Spark SQL)
from pyspark.sql import SparkSession

# 1. Stabilite : taux de reussite et duree moyenne par projet et par jour
STABILITE = """
SELECT project, build_date,
       COUNT(*) AS nb_builds,
       SUM(CASE WHEN status = 'success' THEN 1 ELSE 0 END) AS nb_success,
       ROUND(100 * AVG(CASE WHEN status = 'success' THEN 1 ELSE 0 END), 2) AS success_rate,
       ROUND(AVG(duration_s), 1) AS avg_duration_s
FROM builds
WHERE status IN ('success', 'failure')   -- les builds 'running' sont exclus
GROUP BY project, build_date
"""

# 2. Test instable : 'pass' ET 'fail' sur un meme commit
TESTS_INSTABLES = """
SELECT project, test_name,
       SUM(nb_runs) AS nb_executions,
       COUNT(*) AS nb_commits,
       SUM(flaky) AS nb_commits_flaky
FROM (
    SELECT project, test_name, commit_sha,
           COUNT(*) AS nb_runs,
           CASE WHEN MAX(CASE WHEN status = 'pass' THEN 1 ELSE 0 END) = 1
                 AND MAX(CASE WHEN status = 'fail' THEN 1 ELSE 0 END) = 1
                THEN 1 ELSE 0 END AS flaky
    FROM tests
    GROUP BY project, test_name, commit_sha
) t
GROUP BY project, test_name
"""

# 3. DORA (approximations : pas de donnees de deploiement ni de date de commit)
#    - frequence de deploiement : builds 'push' reussis sur main
#    - delai de livraison       : duree des builds reussis sur main
#    - taux d'echec             : echecs / builds termines sur main
#    - MTTR : du premier echec d'une serie jusqu'au succes suivant
DORA = """
WITH main AS (
    SELECT * FROM builds
    WHERE branch = 'main' AND status IN ('success', 'failure')
),
suite AS (
    SELECT project, status, finished_at,
           LAG(status) OVER (PARTITION BY project
                             ORDER BY finished_at, build_id) AS statut_precedent,
           MIN(CASE WHEN status = 'success' THEN finished_at END)
               OVER (PARTITION BY project ORDER BY finished_at, build_id
                     ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS retabli_a
    FROM main
),
mttr AS (
    SELECT project, TO_DATE(finished_at) AS jour,
           ROUND(AVG(UNIX_TIMESTAMP(retabli_a) - UNIX_TIMESTAMP(finished_at)) / 60, 1) AS mttr_min
    FROM suite
    WHERE status = 'failure'
      AND (statut_precedent IS NULL OR statut_precedent = 'success')
    GROUP BY project, TO_DATE(finished_at)
),
jour AS (
    SELECT project, TO_DATE(finished_at) AS jour,
           SUM(CASE WHEN status = 'success' AND `trigger` = 'push' THEN 1 ELSE 0 END) AS deploiements,
           ROUND(AVG(CASE WHEN status = 'success' THEN duration_s END) / 60, 1) AS lead_time_min,
           ROUND(100 * AVG(CASE WHEN status = 'failure' THEN 1 ELSE 0 END), 2) AS taux_echec
    FROM main
    GROUP BY project, TO_DATE(finished_at)
)
SELECT jour.*, mttr.mttr_min
FROM jour LEFT JOIN mttr USING (project, jour)
"""

REQUETES = {
    "gold_project_stability": STABILITE,
    "gold_flaky_tests": TESTS_INSTABLES,
    "gold_dora": DORA,
}


def main():
    spark = (SparkSession.builder.appName("gold_indicators")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    for nom in ["builds", "tests"]:
        spark.read.format("hudi").load(f"s3a://silver/{nom}").createOrReplaceTempView(nom)

    for table, requete in REQUETES.items():
        resultat = spark.sql(requete)
        resultat.write.mode("overwrite").parquet(f"s3a://gold/{table}")
        print("===", table)
        resultat.orderBy(resultat.columns[0], resultat.columns[1]).show(30, truncate=False)


if __name__ == "__main__":
    main()
