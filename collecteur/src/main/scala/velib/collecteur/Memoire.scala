package velib.collecteur

import io.circe.Json
import velib.modele.Validation

/** L'API renvoie toujours toutes les stations. On ne publie que celles dont le relevé a changé. */
final case class Memoire(derniers: Map[String, Json] = Map.empty) {

  def trier(i: Instantane): (Memoire, Vector[Message]) = {
    val nouveaux =
      i.stations.map(s => Memoire.cle(s) -> s).filterNot { case (cle, s) => derniers.get(cle).contains(s) }
    (Memoire(derniers ++ nouveaux), nouveaux.map { case (cle, s) => Message(cle, s, i.luA) })
  }
}

object Memoire {

  /** Sans identifiant lisible, le relevé part quand même : le traitement le rangera dans les rejets. */
  def cle(station: Json): String =
    station.hcursor.get[Long]("station_id").fold(_ => "sans-identifiant", _.toString)
}

/** Un relevé prêt à être publié : même clé pour une station, donc même partition et ordre conservé. */
final case class Message(cle: String, source: Json, luA: Long) {
  def valeur: String = Validation.enveloppe(source, luA)

  def horodatageMs: Long = luA * 1000
}
