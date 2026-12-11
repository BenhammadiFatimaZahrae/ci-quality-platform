# Calcul en continu : taux d'echec des builds sur une fenetre glissante de 5 minutes
# (Structured Streaming). Lit Kafka, affiche les resultats dans la console.
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DUREE = int(os.getenv("STREAM_SECONDS", "240"))  # arret automatique (secondes)
SCHEMA = "build_id STRING, project STRING, status STRING, event_ts STRING"


def taux_echec(evenements):
    """Fenetre de 5 min, avancee de 1 min, par projet."""
    finis = (evenements
             .withColumn("event_ts", F.to_timestamp("event_ts"))
             .filter(F.col("status").isin("success", "failure")
                     & F.col("event_ts").isNotNull())
             .withWatermark("event_ts", "2 minutes"))
    return (finis.groupBy(F.window("event_ts", "5 minutes", "1 minute"), "project")
            .agg(F.count("*").alias("nb_builds"),
                 F.sum(F.when(F.col("status") == "failure", 1).otherwise(0)).alias("nb_echecs"))
            .withColumn("taux_echec_pct", F.round(100 * F.col("nb_echecs") / F.col("nb_builds"), 1))
            .select(F.col("window.start").alias("debut"), F.col("window.end").alias("fin"),
                    "project", "nb_builds", "nb_echecs", "taux_echec_pct"))


def main():
    spark = (SparkSession.builder.appName("stream_failure_rate")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    kafka = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", "kafka:9092")
             .option("subscribe", "builds")
             .option("startingOffsets", "latest")   # seulement les nouveaux builds
             .load())
    evenements = kafka.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("m")).select("m.*")

    requete = (taux_echec(evenements).writeStream
               .outputMode("update").format("console")
               .option("truncate", "false").option("numRows", 10)
               .trigger(processingTime="30 seconds").start())
    print(f"=== Calcul en continu pendant {DUREE} secondes")
    requete.awaitTermination(DUREE)
    requete.stop()
    spark.stop()


if __name__ == "__main__":
    main()
