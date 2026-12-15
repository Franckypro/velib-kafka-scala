package velib.flux

import io.circe.Codec
import io.circe.generic.semiauto.deriveCodec
import velib.modele.{Etat, FicheStation, Releve}

/** Ce qu'on retient d'une station entre deux relevés.
  *
  * @param depuis
  *   heure de lecture à laquelle la station est entrée dans son état actuel
  * @param debutConnu
  *   faux tant qu'aucun changement n'a été vu : la durée dans l'état est alors un minimum
  */
final case class StationSuivie(
    fiche: FicheStation,
    releve: Releve,
    etat: Etat,
    depuis: Long,
    debutConnu: Boolean,
    releves: Long,
    transitions: Long
)

object StationSuivie {
  implicit val codec: Codec[StationSuivie] = deriveCodec
}

final case class Transition(
    stationId: String,
    nom: String,
    zone: String,
    de: Etat,
    vers: Etat,
    a: Long,
    dureeSecondes: Long,
    dureeMinimale: Boolean
)

object Transition {
  implicit val codec: Codec[Transition] = deriveCodec
}

final case class Mouvements(departs: Long, arrivees: Long) {
  def +(autre: Mouvements): Mouvements = Mouvements(departs + autre.departs, arrivees + autre.arrivees)
  def nuls: Boolean = departs == 0 && arrivees == 0
}

object Mouvements {
  val Aucun: Mouvements = Mouvements(0, 0)
  implicit val codec: Codec[Mouvements] = deriveCodec
}

/** Ce qu'un relevé apprend de nouveau. */
final case class Observation(zone: String, mouvements: Mouvements, transition: Option[Transition])

object Suivi {

  /** Cœur du traitement, sans Kafka. Un relevé déjà vu, ou plus ancien que le dernier connu, ne change rien :
    * le collecteur peut donc redémarrer et tout renvoyer sans fausser les compteurs.
    */
  def avancer(
      precedent: Option[StationSuivie],
      fiche: FicheStation,
      r: Releve
  ): Option[(StationSuivie, Observation)] = {
    val etat = Etat.de(r)
    precedent match {
      case None =>
        val debut = StationSuivie(fiche, r, etat, r.luA, debutConnu = false, releves = 1, transitions = 0)
        Some(debut -> Observation(fiche.zone, Mouvements.Aucun, None))

      case Some(p) if r.luA <= p.releve.luA => None

      case Some(p) =>
        val ecart = (r.velos - p.releve.velos).toLong
        val mouvements = Mouvements(departs = math.max(0L, -ecart), arrivees = math.max(0L, ecart))
        val suivie = p.copy(fiche = fiche, releve = r, releves = p.releves + 1)
        if (etat == p.etat) Some(suivie -> Observation(fiche.zone, mouvements, None))
        else {
          val transition =
            Transition(
              fiche.id,
              fiche.nom,
              fiche.zone,
              p.etat,
              etat,
              r.luA,
              r.luA - p.depuis,
              !p.debutConnu
            )
          val changee =
            suivie.copy(etat = etat, depuis = r.luA, debutConnu = true, transitions = p.transitions + 1)
          Some(changee -> Observation(fiche.zone, mouvements, Some(transition)))
        }
    }
  }
}
