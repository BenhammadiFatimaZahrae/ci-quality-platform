# Nettoie Bronze et garde le dernier etat de chaque build (Hudi, upsert)
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, from_json, to_timestamp, to_date, row_number, when

spark = (SparkSession.builder.appName("silver_builds")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

schema = ("build_id STRING, project STRING, branch STRING, commit_sha STRING, "
          "`trigger` STRING, status STRING, started_at STRING, finished_at STRING, "
          "duration_s INT, files_changed INT, lines_changed INT, event_ts STRING")

# 1. Lire Bronze et decoder le JSON
df = (spark.read.parquet("s3a://bronze/builds")
      .select(from_json(col("value"), schema).alias("m")).select("m.*"))
for c in ["started_at", "finished_at", "event_ts"]:
    df = df.withColumn(c, to_timestamp(col(c)))

# 2. Garder les lignes valides
propres = df.filter(
    col("build_id").isNotNull() & col("project").isNotNull()
    & col("started_at").isNotNull() & col("event_ts").isNotNull()
    & col("status").isin("running", "success", "failure")
    & (col("duration_s").isNull() | (col("duration_s") >= 0)))

# 3. Garder le dernier etat de chaque build
ordre = Window.partitionBy("build_id").orderBy(
    col("event_ts").desc(), when(col("status") == "running", 1).otherwise(0))
silver = (propres.withColumn("rang", row_number().over(ordre))
          .filter(col("rang") == 1).drop("rang")
          .withColumn("build_date", to_date(col("started_at"))))

# 4. Upsert dans la table Hudi
options = {
    "hoodie.table.name": "silver_builds",
    "hoodie.datasource.write.recordkey.field": "build_id",
    "hoodie.datasource.write.precombine.field": "event_ts",
    "hoodie.datasource.write.partitionpath.field": "build_date",
    "hoodie.datasource.write.operation": "upsert",
    "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
    "hoodie.upsert.shuffle.parallelism": "2",
    "hoodie.insert.shuffle.parallelism": "2",
}
colonnes = silver.columns
try:
    existant = spark.read.format("hudi").load("s3a://silver/builds").select("build_id", "event_ts")
    silver = silver.join(existant, ["build_id", "event_ts"], "left_anti").select(colonnes)
except Exception:
    print("=== Table absente : premiere ecriture")
silver = silver.persist()
print("=== Lignes a ecrire :", silver.count())

silver.write.format("hudi").options(**options).mode("append").save("s3a://silver/builds")

# 5. Controle
table = spark.read.format("hudi").load("s3a://silver/builds")
print("=== Messages Bronze :", df.count())
print("=== Lignes invalides :", df.count() - propres.count())
print("=== Lignes Silver :", table.count())
print("=== build_id distincts :", table.select("build_id").distinct().count())
table.groupBy("status").count().show()
