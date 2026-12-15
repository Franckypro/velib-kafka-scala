# Compilation : les dépendances sont téléchargées avant de copier le code, pour garder ce calque en cache.
FROM sbtscala/scala-sbt:eclipse-temurin-21.0.13_9_1.13.1_2.13.18 AS construction
WORKDIR /projet
COPY project/build.properties project/plugins.sbt project/
COPY build.sbt ./
RUN sbt update
COPY . .
RUN sbt test collecteur/assembly flux/assembly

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
