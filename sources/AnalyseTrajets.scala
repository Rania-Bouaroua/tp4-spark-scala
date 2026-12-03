package ma.uir.tp4

import org.apache.spark.sql.{Dataset, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel

// Deux classes pour l'API typée (Dataset) : une ligne lue, une ligne produite
case class LongTrajet(conducteur: Int, ville: String, distance_km: Double,
                      conso_reelle: Double)
case class BilanConducteur(conducteur: Int, nb_longs_trajets: Int, km: Double,
                           conso_moyenne: Double)

/** Du bronze (trajets en Parquet) aux tables Gold.
  * Arguments facultatifs, sous la forme clé=valeur :
  *   entree=s3a://bronze/trajets/   depuis=2025-01   cache=non
  */
object AnalyseTrajets {

  // Le schéma attendu, déclaré plutôt que deviné
  val SchemaTrajets: StructType = StructType(Seq(
    StructField("id_trajet", LongType),
    StructField("id_voiture", StringType),
    StructField("conducteur", IntegerType),
    StructField("ville", StringType),
    StructField("debut", TimestampType),
    StructField("type_route", StringType),
    StructField("distance_km", DoubleType),
    StructField("duree_min", IntegerType),
    StructField("carburant_l", DoubleType),
    StructField("mois", StringType)))

  /** Exécute un bloc, lui donne un nom dans la Spark UI et affiche sa durée. */
  def etape[T](nom: String)(bloc: => T)(implicit spark: SparkSession): T = {
    spark.sparkContext.setJobDescription(nom)
    val t0 = System.nanoTime()
    val resultat = bloc
    println(f"$nom%-44s ${(System.nanoTime() - t0) / 1e9}%6.1f s")
    resultat
  }

  def main(args: Array[String]): Unit = {
    val options = args.map(_.split("=", 2)).collect { case Array(c, v) => c -> v }.toMap
    val entree    = options.getOrElse("entree", "s3a://bronze/trajets/")
    val depuis    = options.getOrElse("depuis", "2025-01")
    val avecCache = options.getOrElse("cache", "non") == "oui"

    // Ni master ni nom d'application dans le code : spark-submit les fournit
    implicit val spark: SparkSession = SparkSession.builder().getOrCreate()
    import spark.implicits._
    val t0 = System.nanoTime()
    println(s"Options : entree=$entree depuis=$depuis cache=$avecCache")

    // ---- 1. Lire ----------------------------------------------------------------
    val brut = spark.read.schema(SchemaTrajets).parquet(entree)
      .filter($"mois" >= depuis)              // colonne de partition : dossiers ignorés

    // ---- 2. Nettoyer ------------------------------------------------------------
    val propres = brut
      .filter($"carburant_l".isNotNull && $"carburant_l" > 0)  // capteurs en panne
      .where("distance_km BETWEEN 1 AND 1000")                 // filtre écrit en SQL
      .dropDuplicates("id_trajet")                             // trajets en double
      .withColumn("ville", initcap(trim($"ville")))            // "  RABAT" : "Rabat"
      .na.fill("Inconnue", Seq("ville"))
      .withColumn("conso_reelle", round($"carburant_l" / $"distance_km" * 100, 2))
      .withColumn("vitesse_kmh", round($"distance_km" / $"duree_min" * 60, 1))
      .withColumn("moment",
        when(hour($"debut") < 6, "nuit").when(hour($"debut") < 12, "matin")
          .when(hour($"debut") < 18, "après-midi").otherwise("soir"))
      .drop("duree_min", "carburant_l")

    // ---- 3. Joindre au référentiel (table Iceberg du TP3) -----------------------
    val voitures = spark.table("lake.silver.voitures")
      .select($"id_voiture", $"nom", $"annee", $"origine",
        $"conso_l100".as("conso_annoncee"))

    val enrichis = propres
      .join(voitures, Seq("id_voiture"), "inner")
      .withColumn("ecart_pct",
        round(($"conso_reelle" - $"conso_annoncee") / $"conso_annoncee" * 100, 1))

    if (avecCache) enrichis.persist(StorageLevel.MEMORY_AND_DISK)
    val nbTrajets = etape("1-3 lire, nettoyer, joindre (count)") { enrichis.count() }
    println(s"Trajets valides : $nbTrajets")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")

    println(f"Durée totale : ${(System.nanoTime() - t0) / 1e9}%.1f s")
    spark.stop()
  }
}
