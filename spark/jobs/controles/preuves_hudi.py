# Preuves Hudi : historique, incremental, upsert
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder.appName("preuves_hudi").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
t = "s3a://silver/builds"

actuel = spark.read.format("hudi").load(t)
commits = sorted(r[0] for r in actuel.select("_hoodie_commit_time").distinct().collect())
premier = commits[0]
print("=== Commits :", commits)

# Historique : la table telle qu'elle etait au premier commit
avant = spark.read.format("hudi").option("as.of.instant", premier).load(t)
# Incremental : seulement ce qui a change apres le premier commit
change = (spark.read.format("hudi")
          .option("hoodie.datasource.query.type", "incremental")
          .option("hoodie.datasource.read.begin.instanttime", premier).load(t))

print("=== Lignes avant :", avant.count())
print("=== Lignes maintenant :", actuel.count())
print("=== build_id distincts :", actuel.select("build_id").distinct().count())
print("=== Lignes changees (incremental) :", change.count())
print("=== Upsert : builds passes de running au resultat final")
(avant.filter(col("status") == "running")
 .select("build_id", col("status").alias("avant"))
 .join(change.select("build_id", col("status").alias("apres")), "build_id")
 .show(truncate=False))
