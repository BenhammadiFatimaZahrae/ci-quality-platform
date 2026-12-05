# Controle : build_id reutilises
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, get_json_object, countDistinct

spark = SparkSession.builder.appName("check_ids").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("s3a://bronze/builds").select(
    get_json_object(col("value"), "$.build_id").alias("build_id"),
    get_json_object(col("value"), "$.started_at").alias("started_at"))

par_id = df.groupBy("build_id").agg(countDistinct("started_at").alias("nb_debuts"))
reutilises = par_id.filter(col("nb_debuts") > 1)

print("=== Nombre de build_id :", par_id.count())
print("=== build_id reutilises :", reutilises.count())
reutilises.orderBy("build_id").show(5)
