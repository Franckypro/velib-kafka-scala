package velib.flux

import io.circe.Codec
import io.circe.generic.semiauto.deriveCodec
import io.circe.syntax._
import org.apache.kafka.common.serialization.Serde
import org.apache.kafka.streams.Topology
import org.apache.kafka.streams.kstream.TimeWindows
import org.apache.kafka.streams.processor.api.{FixedKeyProcessor, FixedKeyProcessorContext, FixedKeyRecord}
import org.apache.kafka.streams.scala._
import org.apache.kafka.streams.scala.ImplicitConversions._
import org.apache.kafka.streams.scala.kstream.Materialized
import org.apache.kafka.streams.scala.serialization.Serdes._
import org.apache.kafka.streams.state.{KeyValueStore, Stores}
import velib.modele._

import java.time.Duration

/** Mouvements d'une zone pendant un quart d'heure, tels que publiés dans `velib.zones.activite`. */
final case class ActiviteZone(zone: String, debut: Long, departs: Long, arrivees: Long)

object ActiviteZone {
  implicit val codec: Codec[ActiviteZone] = deriveCodec
}

object Topologie {
  val StoreSuivi = "suivi-stations"
  val StoreActivite = "activite-zones"
  val StoreRejets = "rejets-par-motif"

  val Fenetre: Duration = Duration.ofMinutes(15)

  /** En direct, les relevés arrivent dans l'ordre. En rejeu, une partition peut être lue bien avant une autre
    * : cette marge évite de fermer un quart d'heure trop tôt.
    */
  val Retard: Duration = Duration.ofHours(1)

  implicit val ficheSerde: Serde[FicheStation] = JsonSerde[FicheStation]
  implicit val rejetSerde: Serde[Rejet] = JsonSerde[Rejet]
  implicit val suivieSerde: Serde[StationSuivie] = JsonSerde[StationSuivie]
  implicit val transitionSerde: Serde[Transition] = JsonSerde[Transition]
  implicit val mouvementsSerde: Serde[Mouvements] = JsonSerde[Mouvements]
  implicit val activiteSerde: Serde[ActiviteZone] = JsonSerde[ActiviteZone]
  implicit val observationSerde: Serde[ObservationPubliee] = JsonSerde[ObservationPubliee]

  def construire(): Topology = {
    val flux = new StreamsBuilder()
    flux.addStateStore(
      Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(StoreSuivi), stringSerde, suivieSerde)
    )

    // Les fiches sont petites et utiles à toutes les partitions : chaque instance en garde une copie complète.
    val fiches = flux.globalTable[String, FicheStation](Topics.Fiches)

    val lectures = flux
      .stream[String, String](Topics.Releves)
      .mapValues(message => Validation.lire(message))
      .leftJoin(fiches)((cle, _) => cle, rapprocher)

    val rejets = lectures.flatMapValues(_.left.toOption.toList)
    rejets.to(Topics.Rejetes)
    rejets.groupBy((_, rejet) => rejet.motif).count()(Materialized.as(StoreRejets))

    val observations = lectures
      .flatMapValues(_.toOption.toList)
      .processValues(() => new SuiviStations, StoreSuivi)

    observations.mapValues(o => ObservationPubliee.de(o)).to(Topics.Observations)
    observations.flatMapValues(_.transition.toList).to(Topics.Alertes)

    observations
      .filterNot((_, o) => o.mouvements.nuls)
      .map((_, o) => (o.station.fiche.zone, o.mouvements))
      .groupByKey
      .windowedBy(TimeWindows.ofSizeAndGrace(Fenetre, Retard))
      .reduce(_ + _)(Materialized.as(StoreActivite))
      .toStream
      .map { (zone, m) =>
        val debut = zone.window().startTime()
        (s"${zone.key()} $debut", ActiviteZone(zone.key(), debut.getEpochSecond, m.departs, m.arrivees))
      }
      .to(Topics.Activite)

    flux.build()
  }

  private def rapprocher(
      lecture: Either[Rejet, Releve],
      fiche: FicheStation
  ): Either[Rejet, (FicheStation, Releve)] =
    lecture.flatMap { r =>
      Option(fiche)
        .map(_ -> r)
        .toRight(Rejet("station inconnue", s"aucune fiche pour ${r.stationId}", r.asJson.noSpaces))
    }
}

/** Relie [[Suivi.avancer]] au magasin d'état : une station a toujours la même clé, donc un seul fil la
  * traite.
  */
final class SuiviStations extends FixedKeyProcessor[String, (FicheStation, Releve), Observation] {
  private var contexte: FixedKeyProcessorContext[String, Observation] = _
  private var etats: KeyValueStore[String, StationSuivie] = _

  override def init(c: FixedKeyProcessorContext[String, Observation]): Unit = {
    contexte = c
    etats = c.getStateStore[KeyValueStore[String, StationSuivie]](Topologie.StoreSuivi)
  }

  override def process(message: FixedKeyRecord[String, (FicheStation, Releve)]): Unit = {
    val (fiche, releve) = message.value()
    Suivi.avancer(Option(etats.get(message.key())), fiche, releve).foreach { case (suivie, observation) =>
      etats.put(message.key(), suivie)
      contexte.forward(message.withValue(observation))
    }
  }
}
