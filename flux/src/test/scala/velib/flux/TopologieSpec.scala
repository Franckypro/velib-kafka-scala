package velib.flux

import io.circe.Json
import io.circe.syntax._
import org.apache.kafka.common.serialization.{Serde, StringDeserializer, StringSerializer}
import org.apache.kafka.streams.{StreamsConfig, TestInputTopic, TopologyTestDriver}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import velib.modele._

import java.time.Instant
import java.util.Properties
import scala.jdk.CollectionConverters._

class TopologieSpec extends AnyFunSuite with Matchers {
  import Topologie._

  // 15 décembre 2026, 15 h à Paris : début exact d'un quart d'heure.
  private val T0 = Instant.parse("2026-12-15T14:00:00Z").getEpochSecond

  // Comme dans les vraies données : l'heure annoncée n'avance pas alors que les compteurs changent.
  private val HorlogeFigee = T0 - 1200

  private final class Banc(driver: TopologyTestDriver) {
    private val fiches = entree(Topics.Fiches)
    private val releves = entree(Topics.Releves)

    private def entree(topic: String): TestInputTopic[String, String] =
      driver.createInputTopic(topic, new StringSerializer, new StringSerializer)

    def fiche(id: String, code: String): Unit = {
      val f = FicheStation(id, code, s"Station $id", 48.8, 2.3, 20)
      fiches.pipeInput(id, f.asJson.noSpaces)
    }

    def brut(cle: String, message: String, a: Long): Unit =
      releves.pipeInput(cle, message, Instant.ofEpochSecond(a))

    def releve(id: String, velos: Int, places: Int, a: Long): Unit = {
      val source = Json.obj(
        "station_id" -> id.toLong.asJson,
        "num_bikes_available" -> velos.asJson,
        "num_bikes_available_types" -> List(Map("mechanical" -> velos), Map("ebike" -> 0)).asJson,
        "num_docks_available" -> places.asJson,
        "is_installed" -> 1.asJson,
        "is_renting" -> 1.asJson,
        "is_returning" -> 1.asJson,
        "last_reported" -> HorlogeFigee.asJson
      )
      brut(id, Validation.enveloppe(source, a), a)
    }

    private def sortie[T](topic: String, serde: Serde[T]): List[(String, T)] =
      driver
        .createOutputTopic(topic, new StringDeserializer, serde.deserializer())
        .readKeyValuesToList()
        .asScala
        .map(kv => kv.key -> kv.value)
        .toList

    def alertes(): List[Transition] = sortie(Topics.Alertes, transitionSerde).map(_._2)
    def rejets(): List[Rejet] = sortie(Topics.Rejetes, rejetSerde).map(_._2)
    def activite(): Map[String, ActiviteZone] = sortie(Topics.Activite, activiteSerde).toMap
    def observations(): List[ObservationPubliee] = sortie(Topics.Observations, observationSerde).map(_._2)
    def suivie(id: String): StationSuivie = driver.getKeyValueStore[String, StationSuivie](StoreSuivi).get(id)
  }

  private def avecBanc(essai: Banc => Unit): Unit = {
    val p = new Properties()
    p.setProperty(StreamsConfig.APPLICATION_ID_CONFIG, "essai")
    p.setProperty(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "inutilise:9092")
    val driver = new TopologyTestDriver(construire(), p)
    try essai(new Banc(driver))
    finally driver.close()
  }

  test("une station qui se vide puis se remplit donne deux alertes, avec la durée à vide") {
    avecBanc { b =>
      b.fiche("1", "16107")
      b.releve("1", velos = 2, places = 10, a = T0)
      b.releve("1", velos = 0, places = 12, a = T0 + 60)
      b.releve("1", velos = 0, places = 12, a = T0 + 120)
      b.releve("1", velos = 3, places = 9, a = T0 + 660)

      val alertes = b.alertes()
      alertes.map(t => (t.de, t.vers, t.dureeMinimale)) shouldBe List(
        (Etat.Normale, Etat.Vide, true),
        (Etat.Vide, Etat.Normale, false)
      )
      alertes.last.dureeSecondes shouldBe 600L
      alertes.last.zone shouldBe "Paris 16e"
    }
  }

  test("un relevé renvoyé deux fois, ou en retard, ne compte pas deux fois") {
    avecBanc { b =>
      b.fiche("1", "16107")
      b.releve("1", velos = 8, places = 4, a = T0)
      b.releve("1", velos = 5, places = 7, a = T0 + 60)
      b.releve("1", velos = 5, places = 7, a = T0 + 60)
      b.releve("1", velos = 8, places = 4, a = T0 + 30)

      b.suivie("1").releves shouldBe 2L
      b.suivie("1").releve.velos shouldBe 5
      b.observations().map(o => (o.zone, o.velos, o.departs, o.arrivees, o.a)) shouldBe List(
        ("Paris 16e", 8, 0L, 0L, T0),
        ("Paris 16e", 5, 3L, 0L, T0 + 60)
      )
      b.activite().values.toList shouldBe List(ActiviteZone("Paris 16e", T0, departs = 3, arrivees = 0))
    }
  }

  test("les mouvements d'une zone s'additionnent par quart d'heure, selon l'heure de lecture") {
    avecBanc { b =>
      b.fiche("1", "16107")
      b.fiche("2", "16001")
      b.releve("1", velos = 8, places = 4, a = T0)
      b.releve("2", velos = 1, places = 9, a = T0)
      b.releve("1", velos = 6, places = 6, a = T0 + 300)
      b.releve("1", velos = 5, places = 7, a = T0 + 901)
      b.releve(
        "2",
        velos = 5,
        places = 5,
        a = T0 + 899
      ) // arrive après, mais appartient à la première fenêtre

      b.activite() shouldBe Map(
        s"Paris 16e ${Instant.ofEpochSecond(T0)}" -> ActiviteZone("Paris 16e", T0, 2, 4),
        s"Paris 16e ${Instant.ofEpochSecond(T0 + 900)}" -> ActiviteZone("Paris 16e", T0 + 900, 1, 0)
      )
    }
  }

  test("un message inutilisable part dans les rejets sans arrêter le flux") {
    avecBanc { b =>
      b.fiche("1", "16107")
      b.brut("1", "{cassé", T0)
      b.releve("999", velos = 2, places = 2, a = T0)
      b.releve("1", velos = 2, places = 2, a = T0)

      b.rejets().map(_.motif) shouldBe List("JSON illisible", "station inconnue")
      b.suivie("1").releves shouldBe 1L
      Option(b.suivie("999")) shouldBe None
    }
  }

  test("le résumé met à part les stations muettes") {
    val fiche = FicheStation("1", "16107", "Station 1", 48.8, 2.3, 20)
    val releve = Releve("1", 2, 3, 4, ouverte = true, luA = T0, annonceA = T0)
    val active =
      StationSuivie(fiche, releve, Etat.Normale, T0, debutConnu = false, releves = 4, transitions = 1)
    val muette = active.copy(releve = releve.copy(annonceA = T0 - Resume.Silence - 1))

    val r = Resume.de(Seq(active, muette), Seq(ActiviteZone("Paris 16e", T0, 2, 5)), Map.empty)
    (r.stations, r.muettes, r.parEtat("normale")) shouldBe ((2, 1, 1))
    (r.velosMecaniques, r.velosElectriques, r.relevesTraites) shouldBe ((2, 3, 8L))
    r.mouvements shouldBe Mouvements(2, 5)
  }
}
