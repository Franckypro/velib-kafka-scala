# Vélib' en temps réel avec Scala, Kafka et Spark

[![CI](https://github.com/Franckypro/velib-kafka-scala/actions/workflows/ci.yaml/badge.svg)](https://github.com/Franckypro/velib-kafka-scala/actions/workflows/ci.yaml)

Ce projet suit les 1 525 stations Vélib' de Paris et de sa banlieue. Un collecteur Scala lit l'API publique chaque minute et publie les changements dans Kafka. Un traitement Kafka Streams, aussi en Scala, en tire trois choses :

- l'état de chaque station (normale, vide, pleine, hors service) ;
- une alerte à chaque changement d'état, avec la durée de l'état précédent ;
- les départs et les arrivées de vélos par zone et par quart d'heure.

Une deuxième partie, facultative, analyse ces résultats. Spark Structured Streaming, en Scala, repère les quartiers qui se vident ou se remplissent. Logstash range le tout dans Elasticsearch, et Kibana l'affiche.

![Tableau de bord : carte des stations, zones les plus actives et stations vides](docs/tableau.png)

## Lancer le projet

Il faut seulement Docker. La première construction télécharge les dépendances et peut être longue.

```bash
docker compose up --build
```

Le tableau de bord est sur http://localhost:8090. Les alertes se lisent directement dans Kafka :

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic velib.stations.alertes --from-beginning
```

Sans réseau, on peut rejouer les relevés enregistrés le 15 décembre 2026 :

```bash
docker compose -f compose.yaml -f compose.rejeu.yaml up --build
```

### Avec Spark, Elasticsearch et Kibana

Il faut 6 Go de mémoire pour Docker et environ 10 Go de disque libre.

```bash
docker compose -f compose.yaml -f compose.analyse.yaml up --build
```

Le tableau de bord Kibana est sur http://localhost:5601/app/dashboards#/view/velib. Les premières tendances complètes arrivent après une demi-heure de relevés.

![Tableau de bord Kibana : carte des stations, tendance de chaque quartier et changements d'état](docs/kibana.png)

## Architecture

<img src="docs/architecture.png" width="600" alt="Le collecteur publie les fiches et les relevés dans Kafka. Kafka Streams les valide, suit l'état des stations et écrit quatre topics. Spark lit les observations et écrit les tendances par quartier. Logstash envoie observations, alertes et tendances à Elasticsearch, que lit Kibana.">

Tous les topics portent le préfixe `velib.`. Source du schéma : [`architecture.mmd`](docs/architecture.mmd).

| Module | Rôle |
|---|---|
| `noms` | Noms des quartiers et des topics, partagés par Kafka Streams et Spark |
| `modele` | Types du domaine, validation des relevés, sérialisation JSON, création des topics |
| `collecteur` | Lecture de l'API ou rejeu de fichiers, publication transactionnelle |
| `flux` | Topologie Kafka Streams, API et tableau de bord |
| `tendances` | Traitement Spark Structured Streaming |
| `elastic` | Réglages de Logstash, types des index et tableau de bord Kibana |

La règle métier est dans [`Suivi.scala`](flux/src/main/scala/velib/flux/Suivi.scala), sans aucune dépendance à Kafka. La topologie est dans [`Topologie.scala`](flux/src/main/scala/velib/flux/Topologie.scala), et le calcul Spark dans [`Tendances.scala`](tendances/src/main/scala/velib/tendances/Tendances.scala).

## Comment je sais que les résultats sont justes

`./scripts/verifier.sh` rejoue 35 lectures complètes de l'API dans un vrai Kafka. Le script tue le traitement net (`SIGKILL`) dès ses premiers résultats, le relance, puis renvoie tous les relevés une deuxième fois. À chaque étape, il compare les totaux à un calcul écrit séparément en Python.

| Mesure | Calcul indépendant | Kafka Streams |
|---|---:|---:|
| Relevés traités | 11 968 | 11 968 |
| Départs | 4 259 | 4 259 |
| Arrivées | 3 990 | 3 990 |
| Changements d'état | 647 | 647 |
| Stations vides à la fin | 102 | 102 |
| Stations pleines à la fin | 27 | 27 |
| Vélos disponibles à la fin | 18 974 | 18 974 |

`./scripts/verifier_analyse.sh` fait la même chose jusqu'à Elasticsearch. Spark est tué après 5 lots sur 30 environ, et Logstash dès ses premières écritures. Après la relance, les 757 tendances (une par quartier et par demi-heure glissante) sont comparées champ par champ au calcul Python : aucune ne diffère.

Les deux vérifications tournent à chaque `push`, avec les 18 tests unitaires. Les scripts refusent aussi des enregistrements sans mouvement, qui ne prouveraient rien.

## Choix techniques

- **Exactement une fois.** Le collecteur publie chaque lecture dans une transaction, et le traitement utilise `exactly_once_v2`. Un relevé déjà vu est ignoré : le collecteur peut tout renvoyer sans fausser les compteurs.
- **L'heure de lecture, pas celle de la station.** Pendant l'enregistrement, l'heure `last_reported` fournie par l'API est restée bloquée à 15 h 33 alors que les compteurs changeaient à chaque lecture. Ma première version s'y fiait et ne voyait aucun mouvement. Cette heure ne sert plus qu'à repérer les stations muettes depuis plus d'un jour.
- **Une clé par station.** Tous les relevés d'une station vont dans la même partition, donc dans l'ordre. Le calcul par zone change de clé, et Kafka Streams redistribue les messages.
- **Fiches en `GlobalKTable`.** Ces données sont petites et changent rarement. La jointure se fait sur place, sans redistribution. Le traitement attend que les fiches soient publiées avant de démarrer.
- **Des rejets lisibles.** Un message inutilisable part dans un topic dédié avec son motif et son contenu d'origine. Le flux ne s'arrête pas.
- **Rétention en taille.** Les messages rejoués portent une date ancienne. Une rétention en temps les supprimerait dès leur arrivée.
- **Kafka Streams et Spark n'ont pas le même rôle.** Kafka Streams traite chaque relevé dès son arrivée et garde l'état des stations. Spark calcule des agrégats qui se recouvrent, sur une demi-heure glissante, et les rapporte à la capacité de chaque quartier. À ce volume, Kafka Streams pourrait faire les deux : les séparer permet de rejouer ou de modifier l'analyse sans toucher au suivi.
- **Aucun doublon dans Elasticsearch.** Après une coupure, Spark et Logstash peuvent relire des messages. Chaque document a donc un identifiant tiré de son contenu, et l'offset Kafka lui sert de version : une relecture remplace, et un message ancien ne remplace jamais un plus récent.
- **Kafka Streams 4.2.** C'est la dernière version où le module Scala n'est pas déprécié.

## Limites

- Entre deux lectures, un départ et une arrivée dans la même station s'annulent : les mouvements comptés sont un minimum.
- Un camion qui déplace des vélos compte comme des départs et des arrivées.
- Les tendances de la première demi-heure sont partielles : avant le démarrage, il n'y a pas de relevés.
- Spark lit la capacité des quartiers à son démarrage. Une station ajoutée ensuite n'est comptée qu'à la relance.
- Elasticsearch et Kibana tournent sans mot de passe, et Kafka avec un seul broker et sans chiffrement : c'est un environnement de démonstration.
- Le tableau de bord lit les magasins d'une seule instance. Avec plusieurs, il faudrait interroger chacune d'elles.

## Développer

Avec Java 21 et sbt :

```bash
sbt test            # tests unitaires, sans Kafka
sbt scalafmtAll     # mise en forme
```

Données : [Vélib' Métropole](https://www.velib-metropole.fr/donnees-open-data-gbfs-du-service-velib-metropole), sous [Licence Ouverte](https://www.etalab.gouv.fr/licence-ouverte-open-licence/). Relevés du 15 décembre 2026.
