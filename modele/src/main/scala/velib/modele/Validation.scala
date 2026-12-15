package velib.modele

import io.circe.parser.parse
import io.circe.{Decoder, Json}

/** Le topic d'entrée garde le message de la source tel quel. C'est ici qu'on décide s'il est utilisable. */
object Validation {

  /** Avance d'horloge tolérée entre la station et le collecteur. */
  private val AvanceToleree = 5 * 60L

  /** Enveloppe publiée par le collecteur : le relevé d'origine et l'heure à laquelle il a été lu. */
  def enveloppe(source: Json, luA: Long): String =
    Json.obj("luA" -> Json.fromLong(luA), "source" -> source).noSpaces

  private final case class Brut(releve: Releve, total: Int)

  private val brut: Decoder[Brut] = Decoder.instance { c =>
    val s = c.downField("source")
    for {
      luA <- c.get[Long]("luA")
      id <- s.get[Long]("station_id")
      total <- s.get[Int]("num_bikes_available")
      types <- s.get[List[Map[String, Int]]]("num_bikes_available_types")
      places <- s.get[Int]("num_docks_available")
      installee <- s.get[Int]("is_installed")
      loue <- s.get[Int]("is_renting")
      reprend <- s.get[Int]("is_returning")
      annonceA <- s.get[Long]("last_reported")
    } yield {
      val parType = types.flatten.toMap
      Brut(
        Releve(
          stationId = id.toString,
          mecaniques = parType.getOrElse("mechanical", 0),
          electriques = parType.getOrElse("ebike", 0),
          places = places,
          ouverte = installee == 1 && loue == 1 && reprend == 1,
          luA = luA,
          annonceA = annonceA
        ),
        total
      )
    }
  }

  def lire(message: String): Either[Rejet, Releve] = {
    def rejet(motif: String)(detail: String) = Rejet(motif, detail, message)
    for {
      json <- parse(message).left.map(e => rejet("JSON illisible")(e.message))
      lu <- brut.decodeJson(json).left.map(e => rejet("champ absent ou mal typé")(e.getMessage))
      r = lu.releve
      _ <- Either.cond(
        r.mecaniques >= 0 && r.electriques >= 0 && r.places >= 0,
        (),
        rejet("compteur négatif")(s"${r.mecaniques} / ${r.electriques} / ${r.places}")
      )
      _ <- Either.cond(
        r.velos == lu.total,
        (),
        rejet("total incohérent")(s"${lu.total} annoncés, ${r.velos} dans le détail par type")
      )
      _ <- Either.cond(
        r.annonceA <= r.luA + AvanceToleree,
        (),
        rejet("relevé dans le futur")(s"annoncé à ${r.annonceA}, lu à ${r.luA}")
      )
    } yield r
  }
}
