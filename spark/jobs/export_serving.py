# Copie les tables Gold (Parquet sur S3) vers PostgreSQL (postgres-serving) pour Grafana
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

URL = os.environ.get("SERVING_JDBC_URL", "jdbc:postgresql://postgres-serving:5432/serving")
PROPS = {
    "user": os.environ.get("SERVING_USER", "ci"),
    "password": os.environ.get("SERVING_PASSWORD", "ci_password"),
    "driver": "org.postgresql.Driver",
}
TABLES = ["gold_project_stability", "gold_flaky_tests", "gold_dora", "gold_build_predictions",
          "gold_kafka_ingest_daily", "gold_kafka_partitions"]


def main():
    spark = (SparkSession.builder.appName("export_serving")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    journal = []
    for table in TABLES:
        df = spark.read.parquet(f"s3a://gold/{table}")
        n = df.count()
        # truncate : on vide la table au lieu de la recreer (types definis dans sql/serving_init.sql)
        (df.write.mode("overwrite").option("truncate", "true")
           .jdbc(URL, table, properties=PROPS))
        print(f"=== {table} : {n} lignes exportees")
        journal.append((table, n))

    # Journal des exports : sert a afficher la derniere mise a jour dans Grafana
    (spark.createDataFrame(journal, "table_name STRING, nb_lignes LONG")
     .withColumn("exported_at", F.current_timestamp())
     .write.mode("append").jdbc(URL, "export_log", properties=PROPS))
    print("=== export_log mis a jour")
    spark.stop()


if __name__ == "__main__":
    main()
