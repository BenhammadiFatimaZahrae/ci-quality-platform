# Statistiques d'ingestion Kafka : lit Bronze (qui garde topic, partition, offset, kafka_ts)
# et ecrit 2 tables Gold, exportees ensuite vers Postgres pour Grafana.
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (SparkSession.builder.appName("kafka_ingest_stats")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# 1. Bronze = messages bruts des topics builds et tests
bronze = (spark.read.parquet("s3a://bronze/builds")
          .unionByName(spark.read.parquet("s3a://bronze/tests"))
          .select("topic", "partition", "offset", "kafka_ts", "ingest_date"))

# 2. Messages par topic et par jour
par_jour = (bronze.groupBy("topic", "ingest_date")
            .agg(F.count("*").alias("nb_messages"),
                 F.max("kafka_ts").alias("last_kafka_ts")))

# 3. Etat par partition : volume et dernier offset ingere
par_partition = (bronze.groupBy("topic", F.col("partition").alias("kafka_partition"))
                 .agg(F.count("*").alias("nb_messages"),
                      F.max("offset").alias("last_offset"),
                      F.max("kafka_ts").alias("last_kafka_ts")))

par_jour.write.mode("overwrite").parquet("s3a://gold/gold_kafka_ingest_daily")
par_partition.write.mode("overwrite").parquet("s3a://gold/gold_kafka_partitions")

par_jour.orderBy("topic", "ingest_date").show(50, False)
par_partition.orderBy("topic", "kafka_partition").show(50, False)
spark.stop()
