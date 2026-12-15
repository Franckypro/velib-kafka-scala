ThisBuild / organization := "fr.franckyfouejio"
ThisBuild / version := "1.0.0"
ThisBuild / scalaVersion := "2.13.18"
ThisBuild / scalacOptions ++= Seq(
  "-deprecation",
  "-feature",
  "-unchecked",
  "-Xlint",
  "-Werror",
  "-release:21"
)

// Dernière version où le module Scala de Kafka Streams n'est pas déprécié (il l'est à partir de la 4.3).
val kafka = "4.2.2"
val circe = "0.14.17"
val logback = "1.6.8"

val commun = Seq(
  libraryDependencies += "org.scalatest" %% "scalatest" % "3.2.19" % Test
)

// Jar exécutable : les fichiers META-INF en double sont écartés, sauf les déclarations de services.
def executable(classe: String, nom: String) = Seq(
  libraryDependencies += "ch.qos.logback" % "logback-classic" % logback,
  assembly / mainClass := Some(classe),
  assembly / assemblyJarName := nom,
  assembly / test := {},
  assembly / assemblyMergeStrategy := {
    case PathList("META-INF", "services", _ @_*) => MergeStrategy.concat
    case PathList("META-INF", _ @_*)             => MergeStrategy.discard
    case PathList("module-info.class")           => MergeStrategy.discard
    case _                                       => MergeStrategy.first
  }
)

lazy val racine = (project in file("."))
  .aggregate(modele, collecteur, flux)
  .settings(publish / skip := true, assembly / skip := true)

lazy val modele = project.settings(
  commun,
  assembly / skip := true,
  libraryDependencies ++= Seq(
    "org.apache.kafka" % "kafka-clients" % kafka,
    "io.circe" %% "circe-generic" % circe,
    "io.circe" %% "circe-parser" % circe
  )
)

lazy val collecteur = project
  .dependsOn(modele)
  .settings(commun, executable("velib.collecteur.Collecteur", "collecteur.jar"))

lazy val flux = project
  .dependsOn(modele)
  .settings(
    commun,
    executable("velib.flux.Flux", "flux.jar"),
    libraryDependencies ++= Seq(
      "org.apache.kafka" %% "kafka-streams-scala" % kafka,
      "org.apache.kafka" % "kafka-streams-test-utils" % kafka % Test
    )
  )
