# Predit l'echec d'un build avec MLlib (regression logistique)
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

proba_echec = F.udf(lambda v: float(v[1]), DoubleType())

MODELE = "s3a://gold/models/build_failure"
PREDICTIONS = "s3a://gold/gold_build_predictions"


def preparer(builds):
    """Une ligne par build termine, avec des infos connues AVANT son execution."""
    finis = builds.filter(F.col("status").isin("success", "failure"))
    base = (finis
            .withColumn("label", (F.col("status") == "failure").cast("double"))
            .withColumn("is_main", (F.col("branch") == "main").cast("int")))

    # Historique : les 5 derniers builds du projet termines avant le debut
    passe = finis.select(
        F.col("project").alias("p_project"), F.col("finished_at").alias("p_fin"),
        F.col("build_id").alias("p_id"), F.col("duration_s").alias("p_duree"),
        (F.col("status") == "failure").cast("int").alias("p_echec"))
    paires = base.select("build_id", "project", "started_at").join(
        passe, (F.col("project") == F.col("p_project"))
        & (F.col("p_fin") <= F.col("started_at")))
    rang = Window.partitionBy("build_id").orderBy(F.col("p_fin").desc(), F.col("p_id").desc())
    historique = (paires.withColumn("rang", F.row_number().over(rang))
                  .filter("rang <= 5")
                  .groupBy("build_id")
                  .agg(F.max(F.when(F.col("rang") == 1, F.col("p_echec"))).alias("echec_precedent"),
                       F.avg("p_duree").alias("duree_moy_5")))

    moyenne = finis.agg(F.avg("duration_s")).first()[0]
    return (base.join(historique, "build_id", "left")
            .fillna({"echec_precedent": 0, "duree_moy_5": moyenne}))


def entrainer(donnees):
    # Decoupage temporel : 80 % les plus anciens pour apprendre, 20 % recents pour tester
    donnees = donnees.withColumn("t", F.col("started_at").cast("double"))
    coupure = donnees.approxQuantile("t", [0.8], 0.0)[0]
    train = donnees.filter(F.col("t") <= coupure).cache()
    test = donnees.filter(F.col("t") > coupure).cache()

    # Seuil de decision = part des echecs dans l'apprentissage (classes desequilibrees)
    seuil = train.agg(F.avg("label")).first()[0]

    etapes = [
        StringIndexer(inputCols=["project", "trigger"],
                      outputCols=["project_idx", "trigger_idx"], handleInvalid="keep"),
        OneHotEncoder(inputCols=["project_idx", "trigger_idx"],
                      outputCols=["project_vec", "trigger_vec"]),
        VectorAssembler(inputCols=["project_vec", "trigger_vec", "is_main", "files_changed",
                                   "lines_changed", "echec_precedent", "duree_moy_5"],
                        outputCol="features"),
        LogisticRegression(featuresCol="features", labelCol="label",
                           regParam=0.01, threshold=seuil),
    ]
    return Pipeline(stages=etapes).fit(train), train, test, seuil


def evaluer(predictions, train, test, seuil):
    auc = BinaryClassificationEvaluator(labelCol="label").evaluate(predictions)
    matrice = {(int(r["label"]), int(r["prediction"])): r["count"]
               for r in predictions.groupBy("label", "prediction").count().collect()}
    vp, fp = matrice.get((1, 1), 0), matrice.get((0, 1), 0)
    fn, vn = matrice.get((1, 0), 0), matrice.get((0, 0), 0)
    total = vp + fp + fn + vn

    print("=== Builds apprentissage :", train.count(), "| test :", test.count())
    print("=== Seuil de decision :", round(seuil, 3))
    print("=== AUC :", round(auc, 3), "(0.5 = hasard, 1 = parfait)")
    print("=== Matrice de confusion")
    print("                 predit succes   predit echec")
    print(f"  vrai succes    {vn:>13}   {fp:>12}")
    print(f"  vrai echec     {fn:>13}   {vp:>12}")
    print("=== Precision (echecs annonces qui sont vrais) :", round(vp / max(vp + fp, 1), 3))
    print("=== Rappel (vrais echecs detectes) :", round(vp / max(vp + fn, 1), 3))
    print("=== Exactitude du modele :", round((vp + vn) / max(total, 1), 3))
    print("=== Exactitude de 'toujours succes' :", round((vn + fp) / max(total, 1), 3))


def main():
    spark = (SparkSession.builder.appName("train_model")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    donnees = preparer(spark.read.format("hudi").load("s3a://silver/builds")).cache()
    modele, train, test, seuil = entrainer(donnees)

    # Sauvegarder, recharger, puis predire avec le modele recharge
    modele.write().overwrite().save(MODELE)
    predictions = PipelineModel.load(MODELE).transform(test).cache()
    evaluer(predictions, train, test, seuil)

    resultat = predictions.select(
        "build_id", "project", "started_at", "status",
        F.round(proba_echec("probability"), 3).alias("proba_echec"),
        F.col("prediction").cast("int").alias("echec_predit"))
    resultat.write.mode("overwrite").parquet(PREDICTIONS)
    print("=== Exemples de predictions")
    resultat.orderBy(F.desc("proba_echec")).show(10, truncate=False)


if __name__ == "__main__":
    main()
