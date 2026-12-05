# Partie 2 : Data Lake (Bronze) et Lakehouse Hudi (Silver)

## 1. Rôle

```
Simulateur -> Kafka (builds, tests) -> Bronze (brut) -> Silver (propre)
```

La partie 3 lit les tables Silver pour produire la zone Gold.

## 2. Choix techniques

| Choix | Raison |
|---|---|
| SeaweedFS (API S3) | Remplace MinIO : le téléchargement de l'image `minio/minio` a été refusé (accès refusé) et le binaire officiel retourne HTTP 410. Le service garde le nom `minio`. |
| Spark 3.5.3 | Lecture de Kafka en continu et traitements |
| Hudi 0.15.0, Copy-on-Write | Upserts ; plus simple que Merge-on-Read et adapté à ce volume |
| Bronze en Parquet | Message conservé tel quel dans la colonne `value` |

## 3. Fichiers

| Fichier | Rôle |
|---|---|
| `spark/Dockerfile` | Image Spark avec les bibliothèques Kafka, S3 et Hudi |
| `spark/spark-defaults.conf` | Connexion au stockage S3 et réglages Hudi |
| `spark/jobs/stream_bronze.py` | Kafka vers Bronze, en continu |
| `spark/jobs/silver_builds.py` | Bronze vers table Silver `builds` |
| `spark/jobs/silver_tests.py` | Bronze vers table Silver `tests` |
| `spark/jobs/controles/` | Contrôles et preuves |

Le format des tables est décrit dans [silver.md](silver.md).

## 4. Lancer

```bash
docker compose up -d --build
```

Bronze démarre automatiquement (service `spark-bronze`). Silver se lance à la demande :

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master 'local[2]' --driver-memory 1g /opt/spark/jobs/silver_builds.py

docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master 'local[2]' --driver-memory 1g /opt/spark/jobs/silver_tests.py
```

Les contrôles se lancent de la même façon, depuis `/opt/spark/jobs/controles/`.

Interfaces : Spark http://localhost:8080 ; stockage http://localhost:8888/buckets/

## 5. Règles de nettoyage

| Table | Lignes gardées | Dédoublonnage |
|---|---|---|
| builds | identifiants et dates présents, statut connu, durée positive ou vide | dernier état par `build_id` (`event_ts`) |
| tests | identifiants et date présents, statut connu, durée positive | une ligne par `test_id` |

## 6. Problème rencontré : identifiants réutilisés

Le compteur du simulateur repartait à `B-000001` à chaque redémarrage.
Un contrôle sur Bronze a trouvé 817 `build_id` réutilisés sur 4268.
Correction à la source : l'heure de démarrage est ajoutée à l'identifiant.
Après correction : 0 réutilisé sur 172.

![Avant](captures/e2_13_ids_reutilises.png)
![Après](captures/e2_15_ids_corriges.png)

## 7. Résultats et preuves

### Bronze

![Bronze builds](captures/e2_09_bronze_builds_parquet.png)
![Bronze tests](captures/e2_11_bronze_tests_parquet.png)

### Silver

| Table | Messages Bronze | Lignes Silver | Identifiants distincts |
|---|---|---|---|
| builds (1re exécution) | 349 | 172 | 172 |
| tests | 3438 | 3380 | 3380 |
| builds (2e exécution) | 2343 | 1151 | 1151 |
| tests (2e exécution) | 23391 | 22960 | 22960 |

![Silver builds](captures/e2_16_silver_builds.png)
![Silver tests](captures/e2_17_silver_tests.png)

### Hudi : upsert, requête incrémentale, historique

- Historique : 172 lignes après la 1re écriture, 1151 ensuite.
- Requête incrémentale : 982 lignes changées.
- Upsert : 3 builds passés de `running` à `success`, sans doublon.

![Preuves Hudi](captures/e2_19_preuves_hudi.png)

### Démarrage et reprise

![Application Bronze](captures/e2_21_spark_bronze_actif.png)

Après redémarrage, le nombre de lignes Bronze est égal au nombre de positions
Kafka distinctes (4323 pour builds, 43418 pour tests).

![Reprise](captures/e2_23_reprise_sans_doublon.png)

Toutes les captures, avec leur titre : [partie2_captures.md](partie2_captures.md).

## 8. Limites

- Les programmes Silver relisent tout Bronze à chaque exécution.
- Ils ne sont pas encore planifiés (prévu avec Airflow).
- Bronze produit de nombreux petits fichiers.
- Les identifiants S3 sont des valeurs de test, à ne pas réutiliser ailleurs.
