# Lit les topics Kafka en continu et ecrit les messages bruts dans Bronze
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date

spark = (SparkSession.builder.appName("bronze")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

for topic in ["builds", "tests"]:
    # 1. Lire le topic Kafka en continu
    df = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "kafka:9092")
          .option("subscribe", topic)
          .option("startingOffsets", "earliest")
          .load())

    # 2. Garder le message brut et son origine
    brut = df.select(
        col("key").cast("string").alias("key"),
        col("value").cast("string").alias("value"),
        col("topic"), col("partition"), col("offset"),
        col("timestamp").alias("kafka_ts"),
        to_date(col("timestamp")).alias("ingest_date"))

    # 3. Ecrire dans le stockage toutes les 30 secondes
    (brut.writeStream.format("parquet")
     .option("path", f"s3a://bronze/{topic}")
     .option("checkpointLocation", f"s3a://bronze/_checkpoints/{topic}")
     .partitionBy("ingest_date")
     .trigger(processingTime="30 seconds")
     .start())

spark.streams.awaitAnyTermination()
