# Controle : pas de doublon Kafka apres redemarrage
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("check_reprise").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

for topic in ["builds", "tests"]:
    df = spark.read.parquet(f"s3a://bronze/{topic}")
    print(f"=== {topic} : {df.count()} lignes, "
          f"{df.select('partition', 'offset').distinct().count()} positions Kafka distinctes")
