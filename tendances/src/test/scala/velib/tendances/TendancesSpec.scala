package velib.tendances

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.reflect.runtime.universe.TypeTag

class TendancesSpec extends AnyFunSuite with Matchers with BeforeAndAfterAll {
  private lazy val spark = SparkSession
    .builder()
    .master("local[2]")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.ui.enabled", "false")
    .getOrCreate()

  override def afterAll(): Unit = spark.stop()

  private val QuinzeHeures = Instant.parse("2026-12-15T14:00:00Z").getEpochSecond

  private def observation(station: String, zone: String, departs: Int, arrivees: Int, minute: Int): String =
    s"""{"stationId":"$station","zone":"$zone","departs":$departs,"arrivees":$arrivees,
       |"a":${QuinzeHeures + minute * 60},"nom":"champ ignoré ici"}""".stripMargin

  private def table[T <: Product: TypeTag](colonnes: String*)(lignes: T*): DataFrame =
    spark.createDataFrame(lignes).toDF(colonnes: _*)

  private val places = Seq("Paris 6e" -> 1000L, "Paris 7e" -> 500L)

  private def tendances(observations: String*): Map[(String, String), Row] =
    Tendances
      .calculer(table("value")(observations.map(Tuple1(_)): _*), table("zone", "capacite")(places: _*))
      .collect()
      .map(l => (l.getAs[String]("zone"), l.getAs[String]("fin")) -> l)
      .toMap

  test("un mouvement compte dans les six demi-heures qui le contiennent") {
    val t = tendances(observation("1", "Paris 6e", departs = 4, arrivees = 0, minute = 12))
    t.keys.map(_._2).toSeq.sorted shouldBe
      Seq("14:15", "14:20", "14:25", "14:30", "14:35", "14:40").map(h => s"2026-12-15T$h:00Z")
    t.values.map(_.getAs[Long]("departs")).toSet shouldBe Set(4L)
  }

  test("le rythme est rapporté à une heure et à la capacité du quartier") {
    val t = tendances(
      observation("1", "Paris 6e", departs = 20, arrivees = 0, minute = 3),
      observation("2", "Paris 6e", departs = 0, arrivees = 4, minute = 20),
      observation("3", "Paris 6e", departs = 0, arrivees = 0, minute = 21),
      observation("4", "Paris 7e", departs = 0, arrivees = 5, minute = 10)
    )
    val sixieme = t(("Paris 6e", "2026-12-15T14:30:00Z"))
    sixieme.getAs[Long]("solde") shouldBe -16L
    sixieme.getAs[Double]("rythme") shouldBe -3.2 // 16 vélos en une demi-heure, pour 1 000 places
    sixieme.getAs[String]("tendance") shouldBe "se vide"
    sixieme.getAs[Int]("stationsActives") shouldBe 2
    t(("Paris 7e", "2026-12-15T14:30:00Z")).getAs[String]("tendance") shouldBe "stable"
  }

  test("seule la dernière version d'une fiche compte dans la capacité") {
    val fiches = table("key", "value", "offset")(
      ("1", """{"code":"6001","capacite":20}""", 1),
      ("1", """{"code":"6001","capacite":30}""", 7),
      ("2", """{"code":"6002","capacite":12}""", 3),
      ("3", """{"code":"40001","capacite":28}""", 4)
    )
    Tendances.capacites(fiches).collect().map(l => l.getString(0) -> l.getLong(1)).toMap shouldBe
      Map("Paris 6e" -> 42L, "Banlieue, secteur 40" -> 28L)
  }
}
