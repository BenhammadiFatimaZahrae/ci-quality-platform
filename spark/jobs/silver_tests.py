# Nettoie Bronze et supprime les tests en double (Hudi)
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, to_date

spark = (SparkSession.builder.appName("silver_tests")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

schema = ("test_id STRING, build_id STRING, project STRING, commit_sha STRING, "
          "test_name STRING, status STRING, duration_ms INT, event_ts STRING")

# 1. Lire Bronze et decoder le JSON
df = (spark.read.parquet("s3a://bronze/tests")
      .select(from_json(col("value"), schema).alias("m")).select("m.*")
      .withColumn("event_ts", to_timestamp(col("event_ts"))))

# 2. Garder les lignes valides
propres = df.filter(
    col("test_id").isNotNull() & col("build_id").isNotNull()
    & col("test_name").isNotNull() & col("event_ts").isNotNull()
    & col("status").isin("pass", "fail", "skipped")
    & (col("duration_ms") >= 0))

# 3. Supprimer les doublons
silver = (propres.dropDuplicates(["test_id"])
          .withColumn("test_date", to_date(col("event_ts"))))

# 4. Upsert dans la table Hudi
options = {
    "hoodie.table.name": "silver_tests",
    "hoodie.datasource.write.recordkey.field": "test_id",
    "hoodie.datasource.write.precombine.field": "event_ts",
    "hoodie.datasource.write.partitionpath.field": "test_date",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.upsert.shuffle.parallelism": "2",
    "hoodie.insert.shuffle.parallelism": "2",
}
silver.write.format("hudi").options(**options).mode("append").save("s3a://silver/tests")

# 5. Controle
table = spark.read.format("hudi").load("s3a://silver/tests")
print("=== Messages Bronze :", df.count())
print("=== Lignes invalides :", df.count() - propres.count())
print("=== Lignes Silver :", table.count())
print("=== test_id distincts :", table.select("test_id").distinct().count())
table.groupBy("status").count().show()
