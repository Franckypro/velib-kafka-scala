package velib.flux

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import io.circe.Json
import io.circe.syntax._
import org.apache.kafka.streams.errors.InvalidStateStoreException
import org.apache.kafka.streams.state.{QueryableStoreType, QueryableStoreTypes}
import org.apache.kafka.streams.{KafkaStreams, StoreQueryParameters}
import org.slf4j.LoggerFactory

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.Executors
import scala.jdk.CollectionConverters._
import scala.util.Using
import scala.util.control.NonFatal

/** Sert l'état en lisant directement les magasins de Kafka Streams, sans base de données à côté. */
final class ApiEtat(flux: KafkaStreams, port: Int) {
  private val journal = LoggerFactory.getLogger(getClass)
  private val serveur = HttpServer.create(new InetSocketAddress(port), 0)

  private def magasin[T](nom: String, genre: QueryableStoreType[T]): T =
    flux.store(StoreQueryParameters.fromNameAndType(nom, genre))

  private def suivies(): Vector[StationSuivie] = {
    val lu = magasin(Topologie.StoreSuivi, QueryableStoreTypes.keyValueStore[String, StationSuivie]())
    Using.resource(lu.all())(_.asScala.map(_.value).toVector)
  }

  private def rejets(): Map[String, Long] = {
    val lu = magasin(Topologie.StoreRejets, QueryableStoreTypes.keyValueStore[String, Long]())
    Using.resource(lu.all())(_.asScala.map(e => e.key -> e.value).toMap)
  }

  private def activite(): Vector[ActiviteZone] = {
    val lu = magasin(Topologie.StoreActivite, QueryableStoreTypes.windowStore[String, Mouvements]())
    Using.resource(lu.all()) {
      _.asScala
        .map { e =>
          ActiviteZone(
            e.key.key(),
            e.key.window().startTime().getEpochSecond,
            e.value.departs,
            e.value.arrivees
          )
        }
        .toVector
    }
  }

  def demarrer(): Unit = {
    json("/api/resume")(Resume.de(suivies(), activite(), rejets()).asJson)
    json("/api/zones")(activite().sortBy(a => (a.debut, a.zone)).asJson)
    json("/api/stations")(suivies().map(PointCarte.de).asJson)
    json("/sante", pret = flux.state() == KafkaStreams.State.RUNNING)(
      Json.obj("etat" -> flux.state().name().asJson)
    )
    serveur.createContext("/", echange => page(echange))
    serveur.setExecutor(Executors.newFixedThreadPool(4))
    serveur.start()
    journal.info(s"Tableau de bord sur le port $port")
  }

  def arreter(): Unit = serveur.stop(1)

  private def json(chemin: String, pret: => Boolean = true)(corps: => Json): Unit = {
    serveur.createContext(
      chemin,
      echange =>
        try repondre(echange, if (pret) 200 else 503, "application/json", corps.noSpaces.getBytes(UTF_8))
        catch {
          case _: InvalidStateStoreException => erreur(echange, 503, "état en cours de chargement")
          case NonFatal(e)                   =>
            journal.error(s"Échec sur $chemin", e)
            erreur(echange, 500, "erreur interne")
        }
    )
    ()
  }

  private def erreur(echange: HttpExchange, code: Int, texte: String): Unit =
    repondre(echange, code, "application/json", Json.obj("erreur" -> texte.asJson).noSpaces.getBytes(UTF_8))

  private def page(echange: HttpExchange): Unit =
    if (echange.getRequestURI.getPath == "/") {
      val octets = Using.resource(getClass.getResourceAsStream("/tableau.html"))(_.readAllBytes())
      repondre(echange, 200, "text/html", octets)
    } else repondre(echange, 404, "text/plain", "Page introuvable".getBytes(UTF_8))

  private def repondre(echange: HttpExchange, code: Int, genre: String, octets: Array[Byte]): Unit = {
    echange.getResponseHeaders.set("Content-Type", s"$genre; charset=utf-8")
    echange.getResponseHeaders.set("Cache-Control", "no-store")
    echange.sendResponseHeaders(code, octets.length.toLong)
    Using.resource(echange.getResponseBody)(_.write(octets))
  }
}
