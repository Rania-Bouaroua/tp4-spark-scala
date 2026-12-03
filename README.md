# TP4 : Spark en Scala, du code au cluster

TP4 du module Big Data et IA (UIR, Génie Informatique, 2026/2027) : un job Spark en Scala, compilé avec Maven et soumis par `spark-submit` à un cluster standalone (un master, deux workers et un History Server), puis réglé en mesurant.

## Contenu
- `tp4-spark/` : projet Maven (Scala 2.12.18, Spark 3.5) avec quatre programmes.
  - `Bonjour` : vérifie le cluster.
  - `GenererTrajets` : génère 10 millions de trajets à partir de `lake.silver.voitures` (TP3).
  - `AnalyseTrajets` : nettoyage, agrégations, pivot, fenêtres, Dataset, RDD, UDF, SQL et export CSV.
  - `SilverTrajets` : job réutilisé au TP5.
- `sources/` : les sources fournies par l'énoncé (blocs 2 et 3).
- `docker-compose.yml`, `spark/`, `hive/` : le cluster et le catalogue Iceberg.

## Résultats
- 10 099 964 trajets générés (dix millions et 1 % de doublons), dont 9 849 736 valides.
- Tuning mesuré, un paramètre changé à la fois :

| Exécution | Durée |
|---|---|
| Référence | 273 s |
| Avec cache | 196 s |
| Partitions de shuffle réglées | 120 s |

  La démarche : Spark UI (Jobs, Stages, SQL, Storage), AQE, skew et dimensionnement des exécuteurs.

## Compiler et lancer
```
cd tp4-spark
mvn package
copy target\tp4-spark-1.0.jar ..\deploy\
docker compose up -d
docker compose exec spark /opt/spark/bin/spark-submit --master spark://spark-master:7077 --class ma.uir.tp4.AnalyseTrajets --total-executor-cores 4 --executor-cores 2 --executor-memory 1g deploy/tp4-spark-1.0.jar
```
Interfaces : master 8090, workers 8091 et 8092, History Server 18080, application 4040.

