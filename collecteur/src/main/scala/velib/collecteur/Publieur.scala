package velib.collecteur

import io.circe.syntax._
import org.apache.kafka.clients.producer.{Producer, ProducerRecord}
import velib.modele.{FicheStation, Topics}

import scala.util.control.NonFatal

/** Chaque envoi est une transaction : le traitement voit tout un instantané, ou rien. */
final class Publieur(producteur: Producer[String, String]) {
  producteur.initTransactions()

  def fiches(fiches: Seq[FicheStation]): Unit = transaction {
    fiches.foreach(f => producteur.send(new ProducerRecord(Topics.Fiches, f.id, f.asJson.noSpaces)))
  }

  def releves(messages: Seq[Message]): Unit = transaction {
    messages.foreach { m =>
      producteur.send(
        new ProducerRecord(Topics.Releves, null: Integer, m.horodatageMs: java.lang.Long, m.cle, m.valeur)
      )
    }
  }

  private def transaction(envois: => Unit): Unit = {
    producteur.beginTransaction()
    try { envois; producteur.commitTransaction() }
    catch { case NonFatal(e) => producteur.abortTransaction(); throw e }
  }
}
