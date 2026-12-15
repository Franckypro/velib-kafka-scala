package velib.collecteur

import io.circe.Json
import io.circe.parser.parse
import org.slf4j.LoggerFactory
import velib.modele.FicheStation

import java.io.FileInputStream
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.time.{Duration, Instant}
import java.util.zip.GZIPInputStream
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try, Using}

/** L'état de toutes les stations, lu en une fois. */
final case class Instantane(luA: Long, stations: Vector[Json])

trait Source {
  def fiches(): Vector[FicheStation]
  def instantanes(): Iterator[Instantane]
}

object Gbfs {
  def stations(texte: String): Vector[Json] =
    parse(texte)
      .flatMap(_.hcursor.downField("data").get[Vector[Json]]("stations"))
      .fold(e => throw new IllegalArgumentException("Réponse GBFS inattendue", e), identity)

  def fiches(texte: String): Vector[FicheStation] =
    stations(texte).map(s => FicheStation.depuisGbfs.decodeJson(s).fold(throw _, identity))
}

/** Lecture de l'API publique Vélib' Métropole, toutes les `intervalle` secondes. */
final class SourceDirecte(racine: String, intervalle: Duration) extends Source {
  private val journal = LoggerFactory.getLogger(getClass)
  private val client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build()

  private def telecharger(fichier: String): String = {
    val requete = HttpRequest
      .newBuilder(URI.create(s"$racine/$fichier"))
      .timeout(Duration.ofSeconds(20))
      .header("User-Agent", "velib-kafka-scala")
      .build()
    val reponse = client.send(requete, HttpResponse.BodyHandlers.ofString(UTF_8))
    if (reponse.statusCode() != 200)
      throw new IllegalStateException(s"HTTP ${reponse.statusCode()} sur $fichier")
    reponse.body()
  }

  def fiches(): Vector[FicheStation] = Gbfs.fiches(telecharger("station_information.json"))

  /** Une lecture en échec est journalisée, puis on attend la suivante : l'API peut être indisponible. */
  def instantanes(): Iterator[Instantane] =
    Iterator
      .iterate(Instant.now())(_.plus(intervalle))
      .flatMap { prevue =>
        val attente = Duration.between(Instant.now(), prevue).toMillis
        if (attente > 0) Thread.sleep(attente)
        Try(
          Instantane(Instant.now().getEpochSecond, Gbfs.stations(telecharger("station_status.json")))
        ) match {
          case Success(i)           => Some(i)
          case Failure(NonFatal(e)) =>
            journal.warn("Lecture impossible, nouvel essai au prochain passage", e); None
          case Failure(e) => throw e
        }
      }
}

/** Relit des fichiers enregistrés : mêmes données à chaque fois, sans réseau. */
final class SourceRejeu(dossier: Path) extends Source {
  private val Nom = raw"station_status_(\d+)\.json\.gz".r

  private def lire(fichier: Path): String =
    Using.resource(new GZIPInputStream(new FileInputStream(fichier.toFile)))(f =>
      new String(f.readAllBytes(), UTF_8)
    )

  def fiches(): Vector[FicheStation] = Gbfs.fiches(lire(dossier.resolve("station_information.json.gz")))

  def instantanes(): Iterator[Instantane] =
    Using
      .resource(Files.list(dossier))(_.iterator().asScala.toVector)
      .flatMap(f => Nom.findFirstMatchIn(f.getFileName.toString).map(m => m.group(1).toLong -> f))
      .sortBy(_._1)
      .iterator
      .map { case (instant, fichier) => Instantane(instant, Gbfs.stations(lire(fichier))) }
}
