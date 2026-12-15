package velib.collecteur

import io.circe.Json
import org.apache.kafka.clients.producer.{MockProducer, RoundRobinPartitioner}
import org.apache.kafka.common.serialization.StringSerializer
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import velib.modele.{FicheStation, Topics}

import scala.jdk.CollectionConverters._

class CollecteurSpec extends AnyFunSuite with Matchers {
  private val maintenant = 1797346200L

  private def station(id: Long, velos: Int, releveA: Long = maintenant - 60): Json =
    Json.obj(
      "station_id" -> Json.fromLong(id),
      "num_bikes_available" -> Json.fromInt(velos),
      "last_reported" -> Json.fromLong(releveA)
    )

  private def fiche(id: String) = FicheStation(id, "1001", s"Station $id", 48.8, 2.3, 20)

  private def producteur() = new MockProducer[String, String](
    true,
    new RoundRobinPartitioner(),
    new StringSerializer(),
    new StringSerializer()
  )

  test("seules les stations dont le relevé a changé repartent") {
    val (memoire, premiers) = Memoire().trier(Instantane(maintenant, Vector(station(1, 5), station(2, 8))))
    premiers.map(_.cle) shouldBe Vector("1", "2")
    val (_, suivants) =
      memoire.trier(Instantane(maintenant + 60, Vector(station(1, 5), station(2, 7))))
    suivants.map(_.cle) shouldBe Vector("2")
  }

  test("un message porte l'heure de lecture, même si la station annonce une heure figée") {
    Message("1", station(1, 5, maintenant - 183410645L), maintenant).horodatageMs shouldBe maintenant * 1000
  }

  test("une station nouvelle fait repartir les fiches avant ses relevés") {
    val source = new Source {
      private var appels = 0
      def fiches(): Vector[FicheStation] = {
        appels += 1
        if (appels == 1) Vector(fiche("1")) else Vector(fiche("1"), fiche("2"))
      }
      def instantanes(): Iterator[Instantane] = Iterator(
        Instantane(maintenant, Vector(station(1, 5))),
        Instantane(maintenant + 60, Vector(station(1, 5), station(2, 3)))
      )
    }
    val envois = producteur()
    Collecteur.collecter(source, new Publieur(envois))
    envois.history().asScala.map(r => r.topic() -> r.key()).toList shouldBe List(
      Topics.Fiches -> "1",
      Topics.Releves -> "1",
      Topics.Fiches -> "1",
      Topics.Fiches -> "2",
      Topics.Releves -> "2"
    )
    envois.commitCount() shouldBe 4L
  }

  test("un envoi interrompu est annulé en entier") {
    val envois = producteur()
    val publieur = new Publieur(envois)
    val coupure = LazyList(1, 2).map(n => if (n == 1) fiche("1") else sys.error("coupure"))
    intercept[RuntimeException](publieur.fiches(coupure))
    envois.transactionAborted() shouldBe true
    envois.history().asScala shouldBe empty
  }
}
