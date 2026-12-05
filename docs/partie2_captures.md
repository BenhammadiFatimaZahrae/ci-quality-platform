# Partie 2 : captures d'écran

## Stockage S3 (SeaweedFS)

### 1. Création des buckets bronze, silver et gold

![Création des buckets bronze, silver et gold](captures/e2_01_buckets_crees.png)

### 2. Services Kafka et stockage démarrés

![Services Kafka et stockage démarrés](captures/e2_02_services_stockage.png)

### 3. Liste des buckets avec un client S3

![Liste des buckets avec un client S3](captures/e2_03_buckets_s3_cli.png)

### 4. Les trois buckets dans l'interface web

![Les trois buckets dans l'interface web](captures/e2_04_buckets_web.png)

## Spark

### 5. Relance avec Spark (les buckets existent déjà)

![Relance avec Spark (les buckets existent déjà)](captures/e2_06_compose_up_spark.png)

## Bronze

### 6. Checkpoint : position de lecture dans Kafka

![Checkpoint : position de lecture dans Kafka](captures/e2_07_bronze_checkpoints.png)

### 7. Bronze builds partitionné par date d'ingestion

![Bronze builds partitionné par date d'ingestion](captures/e2_08_bronze_builds_partitions.png)

### 8. Fichiers Parquet de builds

![Fichiers Parquet de builds](captures/e2_09_bronze_builds_parquet.png)

### 9. Bronze tests partitionné par date d'ingestion

![Bronze tests partitionné par date d'ingestion](captures/e2_10_bronze_tests_partitions.png)

### 10. Fichiers Parquet de tests

![Fichiers Parquet de tests](captures/e2_11_bronze_tests_parquet.png)

### 11. Journal d'écriture de Spark

![Journal d'écriture de Spark](captures/e2_12_bronze_spark_metadata.png)

## Qualité des identifiants

### 12. Avant correction : 817 build_id réutilisés

![Avant correction : 817 build_id réutilisés](captures/e2_13_ids_reutilises.png)

### 13. Correction du simulateur

![Correction du simulateur](captures/e2_14_correction_simulateur.png)

### 14. Après correction : 0 build_id réutilisé

![Après correction : 0 build_id réutilisé](captures/e2_15_ids_corriges.png)

## Silver et Hudi

### 15. Silver builds : 172 lignes, une par build

![Silver builds : 172 lignes, une par build](captures/e2_16_silver_builds.png)

### 16. Silver tests : 3380 lignes sans doublon

![Silver tests : 3380 lignes sans doublon](captures/e2_17_silver_tests.png)

### 17. Silver builds après mise à jour : 1151 lignes

![Silver builds après mise à jour : 1151 lignes](captures/e2_18_silver_builds_maj.png)

### 18. Hudi : historique, requête incrémentale et upsert

![Hudi : historique, requête incrémentale et upsert](captures/e2_19_preuves_hudi.png)

### 19. Silver tests après mise à jour : 22960 lignes

![Silver tests après mise à jour : 22960 lignes](captures/e2_20_silver_tests_maj.png)

## Démarrage automatique et reprise

### 20. Application Bronze lancée automatiquement

![Application Bronze lancée automatiquement](captures/e2_21_spark_bronze_actif.png)

### 21. Programme de contrôle de la reprise

![Programme de contrôle de la reprise](captures/e2_22_code_controle_reprise.png)

### 22. Reprise : aucune position Kafka en double

![Reprise : aucune position Kafka en double](captures/e2_23_reprise_sans_doublon.png)
