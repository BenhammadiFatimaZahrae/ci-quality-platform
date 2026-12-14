# Controle qualite sur Silver. Code de sortie 1 si un controle echoue : Airflow voit l'echec.
# Seuils lus dans l'environnement (voir le DAG) : QUALITY_MIN_BUILDS, QUALITY_MIN_TESTS, QUALITY_MAX_AGE_MIN
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

MIN_BUILDS = int(os.environ.get("QUALITY_MIN_BUILDS", "1"))
MIN_TESTS = int(os.environ.get("QUALITY_MIN_TESTS", "1"))
MAX_AGE_MIN = float(os.environ.get("QUALITY_MAX_AGE_MIN", "1440"))


def main():
    spark = (SparkSession.builder.appName("check_quality")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    resultats = []  # (controle, ok, detail)

    def controle(nom, ok, detail):
        resultats.append((nom, bool(ok), detail))

    try:
        builds = spark.read.format("hudi").load("s3a://silver/builds").cache()
        tests = spark.read.format("hudi").load("s3a://silver/tests").cache()
    except Exception as e:  # table absente ou illisible
        print("=== ECHEC : lecture Silver impossible :", str(e)[:300])
        spark.stop()
        sys.exit(1)

    nb_b, nb_t = builds.count(), tests.count()
    controle("builds non vide", nb_b >= MIN_BUILDS, f"{nb_b} lignes (min {MIN_BUILDS})")
    controle("tests non vide", nb_t >= MIN_TESTS, f"{nb_t} lignes (min {MIN_TESTS})")

    n = builds.filter(F.col("build_id").isNull() | F.col("project").isNull()).count()
    controle("builds : build_id / project non nuls", n == 0, f"{n} lignes invalides")

    n = builds.filter(F.col("duration_s") < 0).count()
    controle("builds : duree >= 0", n == 0, f"{n} durees negatives")

    n = builds.filter(~F.col("status").isin("running", "success", "failure")).count()
    controle("builds : statut connu", n == 0, f"{n} statuts inconnus")

    n = tests.filter(F.col("test_id").isNull() | F.col("build_id").isNull()).count()
    controle("tests : test_id / build_id non nuls", n == 0, f"{n} lignes invalides")

    n = tests.filter(~F.col("status").isin("pass", "fail", "skipped")).count()
    controle("tests : statut connu", n == 0, f"{n} statuts inconnus")

    # Fraicheur : age (en minutes) du dernier message Silver
    dernier = builds.agg(F.max(F.col("event_ts").cast("long"))).first()[0]
    now = spark.sql("SELECT unix_timestamp() AS t").first()["t"]
    age = None if dernier is None else (now - dernier) / 60.0
    controle("fraicheur des donnees", age is not None and age <= MAX_AGE_MIN,
             "aucune donnee" if age is None else f"dernier message il y a {age:.1f} min (max {MAX_AGE_MIN:.0f})")

    print("=== CONTROLE QUALITE")
    for nom, ok, detail in resultats:
        print(f"  [{'OK' if ok else 'ECHEC'}] {nom} : {detail}")
    echecs = [r for r in resultats if not r[1]]
    print(f"=== {len(resultats) - len(echecs)}/{len(resultats)} controles reussis")

    spark.stop()
    sys.exit(1 if echecs else 0)


if __name__ == "__main__":
    main()
