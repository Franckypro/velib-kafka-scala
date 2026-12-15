package velib.collecteur

import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig}
import org.apache.kafka.common.serialization.StringSerializer
import org.slf4j.LoggerFactory
import velib.modele.CreationTopics

import java.nio.file.Path
import java.time.Duration
import java.util.Properties
import scala.util.Using

object Collecteur {
  private val journal = LoggerFactory.getLogger(getClass)
  private val ApiVelib = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole"

  def main(args: Array[String]): Unit = {
    val serveurs = sys.env.getOrElse("KAFKA_SERVEURS", "localhost:29092")
    val source = sys.env.get("REJEU_DOSSIER") match {
      case Some(dossier) => new SourceRejeu(Path.of(dossier))
      case None          =>
        new SourceDirecte(
          sys.env.getOrElse("API_VELIB", ApiVelib),
          Duration.ofSeconds(sys.env.getOrElse("INTERVALLE_SECONDES", "60").toLong)
        )
    }
    Using
      .resource(Admin.create(proprietes(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG -> serveurs)))(
        CreationTopics.creer
      )
    Using.resource(new KafkaProducer[String, String](reglages(serveurs)))(p =>
      collecter(source, new Publieur(p))
    )
  }

  def collecter(source: Source, publieur: Publieur): Unit = {
    val fiches = source.fiches()
    publieur.fiches(fiches)
    journal.info(s"${fiches.size} fiches de stations publiées")

    source.instantanes().foldLeft((Memoire(), fiches.map(_.id).toSet)) {
      case ((memoire, connues), instantane) =>
        val (suivante, messages) = memoire.trier(instantane)
        // Une station apparue depuis le démarrage : sa fiche doit partir avant son premier relevé.
        val aJour =
          if (messages.forall(m => connues(m.cle))) connues
          else { val f = source.fiches(); publieur.fiches(f); connues ++ f.map(_.id) ++ messages.map(_.cle) }
        publieur.releves(messages)
        journal.info(s"${instantane.stations.size} stations lues, ${messages.size} relevés nouveaux publiés")
        (suivante, aJour)
    }
    journal.info("Fin de la source")
  }

  private def reglages(serveurs: String): Properties = proprietes(
    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG -> serveurs,
    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG -> classOf[StringSerializer].getName,
    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG -> classOf[StringSerializer].getName,
    ProducerConfig.TRANSACTIONAL_ID_CONFIG -> "collecteur-velib",
    ProducerConfig.ACKS_CONFIG -> "all",
    ProducerConfig.COMPRESSION_TYPE_CONFIG -> "lz4",
    ProducerConfig.LINGER_MS_CONFIG -> "20"
  )

  private def proprietes(valeurs: (String, String)*): Properties = {
    val p = new Properties()
    valeurs.foreach { case (cle, valeur) => p.setProperty(cle, valeur) }
    p
  }
}
