package velib.modele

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
