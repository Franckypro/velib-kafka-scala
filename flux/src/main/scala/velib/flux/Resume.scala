package velib.flux

import io.circe.Encoder
import io.circe.generic.semiauto.deriveEncoder
import velib.modele.Etat

/** Les chiffres d'ensemble, calculés à partir des magasins d'état. */
final case class Resume(
    dernierReleve: Long,
    stations: Int,
    parEtat: Map[String, Int],
    muettes: Int,
    velosMecaniques: Int,
    velosElectriques: Int,
    places: Int,
    relevesTraites: Long,
    transitions: Long,
    mouvements: Mouvements,
    rejets: Map[String, Long]
)

object Resume {
  implicit val encoder: Encoder[Resume] = deriveEncoder

  /** Une station muette n'a pas donné d'heure depuis plus d'un jour : ses chiffres ne valent plus rien. */
  val Silence: Long = 24 * 3600L

  def muette(s: StationSuivie): Boolean = s.releve.luA - s.releve.annonceA > Silence

  def de(suivies: Seq[StationSuivie], activite: Seq[ActiviteZone], rejets: Map[String, Long]): Resume = {
    val dernier = suivies.map(_.releve.luA).maxOption.getOrElse(0L)
    val (muettes, vivantes) = suivies.partition(muette)
    Resume(
      dernierReleve = dernier,
      stations = suivies.size,
      parEtat = Etat.tous.map(e => e.nom -> vivantes.count(_.etat == e)).toMap,
      muettes = muettes.size,
      velosMecaniques = vivantes.map(_.releve.mecaniques).sum,
      velosElectriques = vivantes.map(_.releve.electriques).sum,
      places = vivantes.map(_.releve.places).sum,
      relevesTraites = suivies.map(_.releves).sum,
      transitions = suivies.map(_.transitions).sum,
      mouvements = activite.map(a => Mouvements(a.departs, a.arrivees)).foldLeft(Mouvements.Aucun)(_ + _),
      rejets = rejets
    )
  }
}

/** Une station, réduite à ce que la carte affiche. */
final case class PointCarte(
    id: String,
    nom: String,
    zone: String,
    lat: Double,
    lon: Double,
    mecaniques: Int,
    electriques: Int,
    places: Int,
    etat: String,
    depuis: Long,
    debutConnu: Boolean
)

object PointCarte {
  implicit val encoder: Encoder[PointCarte] = deriveEncoder

  def de(s: StationSuivie): PointCarte = PointCarte(
    id = s.fiche.id,
    nom = s.fiche.nom,
    zone = s.fiche.zone,
    lat = s.fiche.lat,
    lon = s.fiche.lon,
    mecaniques = s.releve.mecaniques,
    electriques = s.releve.electriques,
    places = s.releve.places,
    etat = if (Resume.muette(s)) "muette" else s.etat.nom,
    depuis = s.depuis,
    debutConnu = s.debutConnu
  )
}
