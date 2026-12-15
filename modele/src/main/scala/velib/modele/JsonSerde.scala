package velib.modele

import io.circe.syntax._
import io.circe.{Decoder, Encoder}
import io.circe.parser.decode
import org.apache.kafka.common.errors.SerializationException
import org.apache.kafka.common.serialization.{Deserializer, Serde, Serdes, Serializer}

import java.nio.charset.StandardCharsets.UTF_8

/** Sérialisation JSON pour Kafka. `null` reste `null` : c'est une suppression dans un topic compacté. */
object JsonSerde {
  def apply[T >: Null: Encoder: Decoder]: Serde[T] = {
    val ecrire: Serializer[T] = (_: String, valeur: T) =>
      if (valeur == null) null else valeur.asJson.noSpaces.getBytes(UTF_8)
    val lire: Deserializer[T] = (_: String, octets: Array[Byte]) =>
      if (octets == null) null
      else decode[T](new String(octets, UTF_8)).fold(e => throw new SerializationException(e), identity)
    Serdes.serdeFrom(ecrire, lire)
  }
}
