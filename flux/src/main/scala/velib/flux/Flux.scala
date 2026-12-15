package velib.flux

import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.consumer.{ConsumerConfig, KafkaConsumer}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse
import org.apache.kafka.streams.{KafkaStreams, StreamsConfig}
import org.slf4j.LoggerFactory
import velib.modele.{CreationTopics, Topics}

import java.time.Duration
import java.util.Properties
import java.util.concurrent.CountDownLatch
import scala.annotation.tailrec
import scala.jdk.CollectionConverters._
import scala.util.Using

object Flux {
  private val journal = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit = {
    val serveurs = sys.env.getOrElse("KAFKA_SERVEURS", "localhost:29092")
    Using.resource(Admin.create(proprietes("bootstrap.servers" -> serveurs)))(CreationTopics.creer)
    attendreLesFiches(serveurs)

    val topologie = Topologie.construire()
    journal.info(s"Topologie :\n${topologie.describe()}")
    val flux = new KafkaStreams(topologie, reglages(serveurs))
    val api = new ApiEtat(flux, sys.env.getOrElse("PORT_API", "8090").toInt)
    val fin = new CountDownLatch(1)

    // Une erreur imprévue arrête l'application : Docker la relance, et elle reprend au dernier point validé.
    flux.setUncaughtExceptionHandler { (e: Throwable) =>
      journal.error("Erreur imprévue, arrêt de l'application", e)
      StreamThreadExceptionResponse.SHUTDOWN_CLIENT
    }
    flux.setStateListener((nouveau, _) => if (nouveau == KafkaStreams.State.ERROR) fin.countDown())
    sys.addShutdownHook { api.arreter(); flux.close(Duration.ofSeconds(20)); () }

    flux.start()
    api.demarrer()
    fin.await()
    sys.exit(1)
  }

  /** Sans fiches, tous les relevés seraient rejetés. Elles arrivent en une transaction : en lecture validée,
    * une partition passe de vide à complète d'un seul coup.
    */
  private def attendreLesFiches(serveurs: String): Unit = {
    val partitions = (0 until Topics.Partitions).map(new TopicPartition(Topics.Fiches, _)).asJava
    val reglages = proprietes(
      ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG -> serveurs,
      ConsumerConfig.ISOLATION_LEVEL_CONFIG -> "read_committed",
      ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG -> classOf[StringDeserializer].getName,
      ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG -> classOf[StringDeserializer].getName
    )
    Using.resource(new KafkaConsumer[String, String](reglages)) { lecteur =>
      @tailrec def verifier(): Unit =
        if (lecteur.endOffsets(partitions).values().asScala.exists(_ == 0L)) {
          journal.info("En attente des fiches de stations")
          Thread.sleep(1000)
          verifier()
        }
      verifier()
    }
  }

  private def reglages(serveurs: String): Properties = proprietes(
    StreamsConfig.APPLICATION_ID_CONFIG -> "velib-flux",
    StreamsConfig.BOOTSTRAP_SERVERS_CONFIG -> serveurs,
    StreamsConfig.PROCESSING_GUARANTEE_CONFIG -> StreamsConfig.EXACTLY_ONCE_V2,
    StreamsConfig.NUM_STREAM_THREADS_CONFIG -> "2",
    StreamsConfig.COMMIT_INTERVAL_MS_CONFIG -> "1000",
    StreamsConfig.REPLICATION_FACTOR_CONFIG -> "1",
    StreamsConfig.STATE_DIR_CONFIG -> sys.env.getOrElse("DOSSIER_ETAT", "/tmp/velib-flux"),
    StreamsConfig.consumerPrefix("auto.offset.reset") -> "earliest"
  )

  private def proprietes(valeurs: (String, String)*): Properties = {
    val p = new Properties()
    valeurs.foreach { case (cle, valeur) => p.setProperty(cle, valeur) }
    p
  }
}
