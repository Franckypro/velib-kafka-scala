package velib.modele

import io.circe.generic.semiauto.deriveCodec
import io.circe.{Codec, Decoder, Encoder}

/** Ce qui ne change presque jamais : où est la station et combien de vélos elle accueille. */
final case class FicheStation(
    id: String,
    code: String,
    nom: String,
    lat: Double,
    lon: Double,
    capacite: Int
) {
  def zone: String = Zone.depuisCode(code)
}

object FicheStation {
  implicit val codec: Codec[FicheStation] = deriveCodec

  /** Lecture d'une station du fichier GBFS `station_information`. */
  val depuisGbfs: Decoder[FicheStation] = Decoder.instance { c =>
    for {
      id <- c.get[Long]("station_id")
      code <- c.get[String]("stationCode")
      nom <- c.get[String]("name")
      lat <- c.get[Double]("lat")
      lon <- c.get[Double]("lon")
      capacite <- c.get[Int]("capacity")
    } yield FicheStation(id.toString, code, nom.trim, lat, lon, capacite)
  }
}

object Zone {

  /** Le code station commence par l'arrondissement (01 à 20) ; au-delà, c'est un secteur de banlieue. */
  def depuisCode(code: String): String =
    code.toIntOption.map(_ / 1000) match {
      case Some(1)                      => "Paris 1er"
      case Some(n) if n >= 2 && n <= 20 => s"Paris ${n}e"
      case Some(n) if n > 20            => s"Banlieue, secteur $n"
      case _                            => "Zone inconnue"
    }
}

/** Un relevé valide d'une station. Les instants sont en secondes depuis 1970.
  *
  * @param luA
  *   heure de lecture de l'API : c'est elle qui ordonne les relevés
  * @param annonceA
  *   heure annoncée par la station (`last_reported`). Elle peut rester figée alors que les compteurs bougent
  *   : elle ne sert qu'à repérer les stations muettes depuis longtemps.
  */
final case class Releve(
    stationId: String,
    mecaniques: Int,
    electriques: Int,
    places: Int,
    ouverte: Boolean,
    luA: Long,
    annonceA: Long
) {
  def velos: Int = mecaniques + electriques
}

object Releve {
  implicit val codec: Codec[Releve] = deriveCodec
}

sealed abstract class Etat(val nom: String)

object Etat {
  case object Normale extends Etat("normale")
  case object Vide extends Etat("vide")
  case object Pleine extends Etat("pleine")
  case object HorsService extends Etat("hors service")

  val tous: List[Etat] = List(Normale, Vide, Pleine, HorsService)

  def de(r: Releve): Etat =
    if (!r.ouverte) HorsService
    else if (r.velos == 0) Vide
    else if (r.places == 0) Pleine
    else Normale

  implicit val codec: Codec[Etat] = Codec.from(
    Decoder.decodeString.emap(n => tous.find(_.nom == n).toRight(s"état inconnu : $n")),
    Encoder.encodeString.contramap(_.nom)
  )
}

/** Un message écarté, avec la raison et le contenu d'origine pour pouvoir le rejouer. */
final case class Rejet(motif: String, detail: String, message: String)

object Rejet {
  implicit val codec: Codec[Rejet] = deriveCodec
}
