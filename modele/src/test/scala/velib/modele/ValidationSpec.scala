package velib.modele

import io.circe.parser.parse
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class ValidationSpec extends AnyFunSuite with Matchers with EitherValues {

  // Relevé réel du 15 décembre 2026, station Benjamin Godard - Victor Hugo.
  private val reel =
    """{"station_id":213688169,"num_bikes_available":33,"numBikesAvailable":33,
      |"num_bikes_available_types":[{"mechanical":5},{"ebike":28}],"num_docks_available":2,"numDocksAvailable":2,
      |"is_installed":1,"is_returning":1,"is_renting":1,"last_reported":1797345188,"stationCode":"16107",
      |"station_opening_hours":null}""".stripMargin

  private def publie(source: String, luA: Long = 1797345200L) =
    Validation.enveloppe(parse(source).value, luA)

  test("un relevé réel est lu, avec le détail par type de vélo") {
    Validation.lire(publie(reel)).value shouldBe
      Releve("213688169", 5, 28, 2, ouverte = true, luA = 1797345200L, annonceA = 1797345188L)
  }

  test("plus de vélos que de bornes n'est pas une erreur : les stations débordent vraiment") {
    Validation.lire(publie(reel.replace(":33", ":60").replace(":28", ":55"))).value.velos shouldBe 60
  }

  test("chaque défaut a son motif, et le message d'origine est conservé") {
    val cas = Map(
      "JSON illisible" -> "{pas du json",
      "champ absent ou mal typé" -> publie(reel.replace("last_reported", "autre_champ")),
      "compteur négatif" -> publie(reel.replace("num_docks_available\":2", "num_docks_available\":-1")),
      "total incohérent" -> publie(reel.replace("num_bikes_available\":33", "num_bikes_available\":30")),
      "relevé dans le futur" -> publie(reel, luA = 1797345188L - 301)
    )
    cas.foreach { case (motif, texte) =>
      val rejet = Validation.lire(texte).left.value
      rejet.motif shouldBe motif
      rejet.message shouldBe texte
    }
  }

  test("l'état vient de l'ouverture, puis des vélos, puis des places") {
    val r = Validation.lire(publie(reel)).value
    Etat.de(r) shouldBe Etat.Normale
    Etat.de(r.copy(places = 0)) shouldBe Etat.Pleine
    Etat.de(r.copy(mecaniques = 0, electriques = 0)) shouldBe Etat.Vide
    Etat.de(r.copy(mecaniques = 0, electriques = 0, places = 0)) shouldBe Etat.Vide
    Etat.de(r.copy(ouverte = false)) shouldBe Etat.HorsService
  }

  test("la zone se lit dans le code, même sans son zéro de tête") {
    Zone.depuisCode("16107") shouldBe "Paris 16e"
    Zone.depuisCode("9020") shouldBe "Paris 9e"
    Zone.depuisCode("1013") shouldBe "Paris 1er"
    Zone.depuisCode("40001") shouldBe "Banlieue, secteur 40"
    Zone.depuisCode("abc") shouldBe "Zone inconnue"
  }

  test("un objet écrit puis relu est identique, et null reste null") {
    val serde = JsonSerde[FicheStation]
    val fiche = FicheStation("1", "16107", "Benjamin Godard - Victor Hugo", 48.86, 2.27, 35)
    serde.deserializer().deserialize("t", serde.serializer().serialize("t", fiche)) shouldBe fiche
    Option(serde.serializer().serialize("t", null)) shouldBe None
    Option(serde.deserializer().deserialize("t", null)) shouldBe None
  }
}
