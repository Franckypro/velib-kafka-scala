package velib.modele

import org.apache.kafka.clients.admin.{Admin, NewTopic}
import org.apache.kafka.common.errors.TopicExistsException

import java.util.concurrent.ExecutionException
import scala.jdk.CollectionConverters._

object CreationTopics {
  import Topics._

  // Les messages portent l'heure de lecture. Avec une rétention en temps, rejouer un enregistrement ancien
  // ferait supprimer les messages dès leur arrivée : la rétention est donc limitée en taille.
  private val parTaille = Map("retention.ms" -> "-1", "retention.bytes" -> (256L * 1024 * 1024).toString)
  private val compacte = Map("cleanup.policy" -> "compact")

  val configurations: Map[String, Map[String, String]] =
    Map(
      Fiches -> compacte,
      Releves -> parTaille,
      Rejetes -> parTaille,
      Observations -> parTaille,
      Alertes -> parTaille,
      Activite -> compacte,
      Tendances -> compacte
    )

  /** Crée les topics absents. Le collecteur et le traitement l'appellent tous les deux, dans n'importe quel
    * ordre.
    */
  def creer(admin: Admin): Unit = {
    val demandes = configurations.map { case (nom, config) =>
      new NewTopic(nom, Partitions, 1.toShort).configs(config.asJava)
    }
    admin.createTopics(demandes.toList.asJava).values().asScala.foreach { case (_, futur) =>
      try futur.get()
      catch { case e: ExecutionException if e.getCause.isInstanceOf[TopicExistsException] => () }
    }
  }
}
