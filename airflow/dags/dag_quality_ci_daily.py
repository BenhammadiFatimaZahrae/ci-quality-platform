"""DAG quotidien : Silver -> controle qualite -> indicateurs Gold -> stats Kafka -> modele MLlib -> export Postgres.

Les jobs tournent en mode local dans le conteneur Airflow (SPARK_MASTER=local[2]) pour ne pas
concurrencer le streaming Bronze sur le petit worker du cluster. Mettre
SPARK_MASTER=spark://spark-master:7077 pour utiliser le cluster.
Les jars (S3A, Hudi, Postgres) sont deja dans /opt/spark/jars : pas de --packages.
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK_MASTER = os.environ.get("SPARK_MASTER", "local[2]")
JOBS = "/opt/spark/jobs"
SUBMIT = (f"spark-submit --master {SPARK_MASTER} --driver-memory 1g "
          "--conf spark.ui.enabled=false "
          "--conf spark.sql.shuffle.partitions=4 "
          "--conf spark.driver.extraJavaOptions=-Duser.timezone=UTC ")

# Seuils du controle qualite, modifiables sans toucher au code :
#   airflow variables set quality_min_builds 99999999   -> fait echouer le controle (demo)
SEUILS = ("QUALITY_MIN_BUILDS={{ var.value.get('quality_min_builds', '1') }} "
          "QUALITY_MIN_TESTS={{ var.value.get('quality_min_tests', '1') }} "
          "QUALITY_MAX_AGE_MIN={{ var.value.get('quality_max_age_min', '1440') }} ")

with DAG(
    dag_id="quality_ci_daily",
    description="Indicateurs de qualite CI/CD : calcul quotidien",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["ci-quality", "spark"],
) as dag:
    silver_builds = BashOperator(
        task_id="silver_builds", bash_command=f"{SUBMIT} {JOBS}/silver_builds.py")
    silver_tests = BashOperator(
        task_id="silver_tests", bash_command=f"{SUBMIT} {JOBS}/silver_tests.py")
    check_quality = BashOperator(
        task_id="check_data_quality", bash_command=f"{SEUILS}{SUBMIT} {JOBS}/check_quality.py")
    compute = BashOperator(
        task_id="compute_indicators", bash_command=f"{SUBMIT} {JOBS}/gold_indicators.py")
    kafka_stats = BashOperator(
        task_id="kafka_ingest_stats", bash_command=f"{SUBMIT} {JOBS}/kafka_ingest_stats.py")
    retrain = BashOperator(
        task_id="retrain_model", bash_command=f"{SUBMIT} {JOBS}/train_model.py")
    export = BashOperator(
        task_id="export_to_serving", bash_command=f"{SUBMIT} {JOBS}/export_serving.py")

    silver_builds >> silver_tests >> check_quality >> compute >> kafka_stats >> retrain >> export
