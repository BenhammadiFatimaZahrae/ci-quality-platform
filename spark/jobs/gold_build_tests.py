# Joint builds et tests (DataFrames) et ajoute des colonnes derivees
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SORTIE = "s3a://gold/gold_build_tests"


def joindre(builds, tests):
    """Une ligne par build termine, avec le resume de ses tests."""
    finis = (builds.filter(F.col("status").isin("success", "failure"))
             .select("build_id", "project", "branch", "trigger", "status",
                     "build_date", "duration_s", "files_changed"))

    # Resume des tests de chaque build
    resume = tests.groupBy("build_id").agg(
        F.count("*").alias("nb_tests"),
        F.sum(F.when(F.col("status") == "fail", 1).otherwise(0)).alias("nb_tests_fail"),
        F.sum(F.when(F.col("status") == "skipped", 1).otherwise(0)).alias("nb_tests_skipped"),
        F.sum("duration_ms").alias("tests_duration_ms"))

    # Jointure builds <-> tests sur build_id (left : on garde un build sans test)
    return (finis.join(resume, "build_id", "left")
            .fillna(0, ["nb_tests", "nb_tests_fail", "nb_tests_skipped", "tests_duration_ms"])
            .withColumn("is_failure", (F.col("status") == "failure").cast("int"))
            .withColumn("is_main", (F.col("branch") == "main").cast("int")))


def main():
    spark = (SparkSession.builder.appName("gold_build_tests")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    builds = spark.read.format("hudi").load("s3a://silver/builds")
    tests = spark.read.format("hudi").load("s3a://silver/tests")
    resultat = joindre(builds, tests).cache()
    resultat.write.mode("overwrite").parquet(SORTIE)

    print("=== Builds termines (Silver)     :",
          builds.filter(F.col("status").isin("success", "failure")).count())
    print("=== Lignes dans gold_build_tests :", resultat.count())
    print("=== Exemples")
    resultat.select("build_id", "project", "status", "is_failure", "is_main",
                    "nb_tests", "nb_tests_fail", "nb_tests_skipped").show(8, truncate=False)
    print("=== Echecs des tests selon le resultat du build")
    (resultat.groupBy("status")
     .agg(F.count("*").alias("nb_builds"),
          F.round(F.avg("nb_tests_fail"), 2).alias("moy_tests_fail"))
     .show())


if __name__ == "__main__":
    main()
