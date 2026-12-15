# Compilation : les dépendances sont téléchargées avant de copier le code, pour garder ce calque en cache.
FROM sbtscala/scala-sbt:eclipse-temurin-21.0.13_9_1.13.1_2.13.18 AS construction
WORKDIR /projet
COPY project/build.properties project/plugins.sbt project/
COPY build.sbt ./
RUN sbt collecteur/update flux/update
COPY noms noms
COPY modele modele
COPY collecteur collecteur
COPY flux flux
RUN sbt modele/test collecteur/test flux/test collecteur/assembly flux/assembly

# Spark est construit à part : on peut lancer le projet de base sans le télécharger.
FROM construction AS construction-spark
RUN sbt tendances/update
COPY tendances tendances
RUN sbt tendances/test tendances/assembly

FROM eclipse-temurin:21-jre AS base
RUN useradd --create-home velib && mkdir /etat && chown velib /etat
USER velib
WORKDIR /home/velib

FROM base AS collecteur
COPY --from=construction /projet/collecteur/target/scala-2.13/collecteur.jar app.jar
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=70", "-jar", "app.jar"]

FROM base AS flux
COPY --from=construction /projet/flux/target/scala-2.13/flux.jar app.jar
EXPOSE 8090
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=50", "-jar", "app.jar"]

FROM apache/spark:4.2.1-scala2.13-java21-ubuntu AS tendances
USER root
RUN mkdir /reprise && chown spark /reprise
USER spark
COPY --from=construction-spark /projet/tendances/target/scala-2.13/tendances.jar /opt/tendances.jar
EXPOSE 4040
ENTRYPOINT ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "700m", \
  "--conf", "spark.sql.shuffle.partitions=4", "--conf", "spark.sql.session.timeZone=UTC", \
  "--conf", "spark.log.level=WARN", "/opt/tendances.jar"]
