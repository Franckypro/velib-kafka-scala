package velib.tendances

import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{OutputMode, Trigger}
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import velib.modele.{Topics, Zone}

/** Dit quels quartiers se vident ou se remplissent, sur la dernière demi-heure, recalculée toutes les cinq
  * minutes.
  *
  * Chaque résultat a pour clé son quartier et sa fenêtre. Après une coupure, Spark peut en écrire un deux
  * fois : la deuxième écriture remplace la première, sans rien fausser.
  */
object Tendances {
  private val Fenetre = "30 minutes"
  private val Pas = "5 minutes"

  /** En rejeu, une partition peut être lue bien avant une autre : on garde les fenêtres ouvertes une heure.
    */
  private val Retard = "1 hour"

  /** Part de la capacité du quartier gagnée ou perdue en une heure. Dans les relevés enregistrés, trois
    * mesures sur quatre restent en dessous de 3 %.
    */
  private val Seuil = 3.0

  private val schemaObservation = "zone STRING, stationId STRING, departs BIGINT, arrivees BIGINT, a BIGINT"
  private val schemaFiche = "code STRING, capacite INT"

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("velib-tendances").getOrCreate()
    import spark.implicits._

    val serveurs = sys.env.getOrElse("KAFKA_SERVEURS", "localhost:29092")
    def source(topic: String) = Map(
      "kafka.bootstrap.servers" -> serveurs,
      "subscribe" -> topic,
      "startingOffsets" -> "earliest",
      // Les messages d'une transaction annulée par Kafka Streams ne doivent pas être comptés.
      "kafka.isolation.level" -> "read_committed"
    )

    // Les fiches changent rarement : elles sont lues une fois, au démarrage.
    val fiches = spark.read.format("kafka").options(source(Topics.Fiches)).load()
    val parQuartier =
      capacites(fiches.select($"key".cast("string"), $"value".cast("string"), $"offset")).cache()

    val observations = spark.readStream
      .format("kafka")
      .options(source(Topics.Observations))
      .option("maxOffsetsPerTrigger", sys.env.getOrElse("MESSAGES_PAR_LOT", "10000"))
      .load()

    calculer(observations.select($"value".cast("string")), parQuartier)
      .select(concat_ws(" ", $"zone", $"fin").as("key"), to_json(struct("*")).as("value"))
      .writeStream
      .format("kafka")
      .option("kafka.bootstrap.servers", serveurs)
      .option("topic", Topics.Tendances)
      .option("checkpointLocation", sys.env.getOrElse("DOSSIER_REPRISE", "/tmp/velib-tendances"))
      .outputMode(OutputMode.Update())
      .trigger(Trigger.ProcessingTime(s"${sys.env.getOrElse("PAUSE_SECONDES", "10")} seconds"))
      .start()
      .awaitTermination()
  }

  /** Nombre de places par quartier. Le topic peut contenir plusieurs versions d'une fiche : la dernière
    * compte.
    */
  def capacites(fiches: DataFrame): DataFrame = {
    val zone = udf((code: String) => Zone.depuisCode(code))
    fiches
      .groupBy("key")
      .agg(max_by(col("value"), col("offset")).as("value"))
      .select(from_json(col("value"), lit(schemaFiche), java.util.Map.of[String, String]()).as("f"))
      .groupBy(zone(col("f.code")).as("zone"))
      .agg(sum("f.capacite").as("capacite"))
  }

  /** Le calcul lui-même. Il reçoit un flux en production et une simple table dans les tests. */
  def calculer(observations: DataFrame, capacites: DataFrame): DataFrame = {
    val bouge = col("departs") + col("arrivees") > 0
    val rythme = round((col("arrivees") - col("departs")) * 2 * 100 / col("capacite"), 1)
    observations
      .select(from_json(col("value"), lit(schemaObservation), java.util.Map.of[String, String]()).as("o"))
      .select("o.*")
      .withColumn("instant", timestamp_seconds(col("a")))
      .withWatermark("instant", Retard)
      .groupBy(window(col("instant"), Fenetre, Pas), col("zone"))
      .agg(
        sum("departs").as("departs"),
        sum("arrivees").as("arrivees"),
        size(collect_set(when(bouge, col("stationId")))).as("stationsActives")
      )
      .join(broadcast(capacites), Seq("zone"), "left")
      .select(
        col("zone"),
        iso(col("window.start")).as("debut"),
        iso(col("window.end")).as("fin"),
        col("departs"),
        col("arrivees"),
        (col("arrivees") - col("departs")).as("solde"),
        col("stationsActives"),
        col("capacite"),
        rythme.as("rythme"),
        when(rythme <= -Seuil, "se vide")
          .when(rythme >= Seuil, "se remplit")
          .otherwise("stable")
          .as("tendance")
      )
  }

  /** La session Spark est réglée sur UTC, comme les dates des autres topics. */
  private def iso(instant: Column): Column = date_format(instant, "yyyy-MM-dd'T'HH:mm:ss'Z'")
}
