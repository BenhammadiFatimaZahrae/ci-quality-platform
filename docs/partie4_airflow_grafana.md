# Partie 4 : Airflow et Grafana

## Demarrage
    docker compose up -d --build
| Service | URL | Identifiants (.env) |
|---|---|---|
| Airflow | http://localhost:8081 | AIRFLOW_ADMIN_USER / AIRFLOW_ADMIN_PASSWORD |
| Grafana | http://localhost:3000 | GRAFANA_ADMIN_USER / GRAFANA_ADMIN_PASSWORD |
| Postgres de service | localhost:5433 | POSTGRES_SERVING_* |
Le port 8081 evite le conflit avec l'interface Spark (8080).

## Tester Grafana sans pipeline (donnees factices)
    docker compose exec -T postgres-serving psql -U ci -d serving < sql/serving_demo_data.sql
(PowerShell : `Get-Content sql\serving_demo_data.sql | docker compose exec -T postgres-serving psql -U ci -d serving`)

## DAG quality_ci_daily
silver_builds -> silver_tests -> check_data_quality -> compute_indicators -> retrain_model -> export_to_serving

    docker compose exec airflow-scheduler airflow dags trigger quality_ci_daily

## Echec volontaire du controle qualite (demo)
    docker compose exec airflow-scheduler airflow variables set quality_min_builds 99999999
    docker compose exec airflow-scheduler airflow dags trigger quality_ci_daily
La tache check_data_quality passe en rouge, est relancee 2 fois, le DAG s'arrete avant les indicateurs.
Remise a la normale :
    docker compose exec airflow-scheduler airflow variables delete quality_min_builds

## Choix a justifier dans le rapport
- Grafana ne lit pas Hudi : export Gold (Parquet) -> PostgreSQL par export_serving.py.
- Jobs lances en mode local dans Airflow (SPARK_MASTER=local[2]) : le worker Spark (2 coeurs, 1 Go) est deja occupe par le streaming Bronze.
- Les indicateurs DORA sont des approximations calculees a partir des builds (pas de donnees de deploiement reelles).
