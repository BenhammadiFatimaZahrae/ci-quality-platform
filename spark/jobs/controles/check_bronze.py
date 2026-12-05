# Controle : nombre de messages dans Bronze
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("check_bronze").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

for topic in ["builds", "tests"]:
    df = spark.read.parquet(f"s3a://bronze/{topic}")
    print(f"=== {topic} : {df.count()} messages ===")
    df.select("key", "partition", "offset", "value").show(3, truncate=80)
