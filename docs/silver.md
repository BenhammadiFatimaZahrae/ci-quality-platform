# Tables Silver (Hudi, Copy-on-Write)

| Table | Chemin | Cle | Partition |
|---|---|---|---|
| builds | s3a://silver/builds | build_id | build_date |
| tests | s3a://silver/tests | test_id | test_date |

Colonnes : celles de schemas.md, avec les horodatages convertis en timestamp,
plus la colonne de partition. Les colonnes _hoodie_* sont ajoutees par Hudi.

Lecture : spark.read.format("hudi").load("s3a://silver/builds")

Un build peut rester "running" si son resultat n'est pas encore arrive :
l'exclure du calcul des indicateurs.
