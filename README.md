# Activité pratique N°3 : Event Driven Architecture avec Kafka, Spring Cloud Stream et Kafka Streams

```
TP3-Kafka/
├── start-zookeeper.bat / start-kafka.bat    # étape 1 : Kafka 3.9.2 local (Zookeeper 2181, broker 9092)
├── partie1-kafka-local/       test-console.bat + resultat-test-console.txt
├── partie2-kafka-docker/      docker-compose.yml + test-console.sh + resultat-test-console.txt
├── partie3-spring-cloud-stream/   application Spring Boot (port 8095)
└── captures/
```

## Concepts de base (Event Driven Architecture)
- **Architecture pilotée par les événements** : les services ne s'appellent pas directement, ils publient des
  événements dans un **broker** ; les services intéressés s'y abonnent. Producteurs et consommateurs sont
  découplés (dans le temps, dans l'espace, en nombre) et communiquent de façon asynchrone.
- **JMS** (ActiveMQ, Artemis…) : API Java de messagerie, modèles *Queue* (point à point, un seul consommateur
  reçoit le message) et *Topic* (publish/subscribe). Le message est supprimé une fois consommé.
- **Kafka** : plateforme de streaming distribuée. Un **topic** est découpé en **partitions** (journal ordonné,
  append-only) répliquées sur plusieurs **brokers**. Les messages sont **conservés** (rétention) et chaque
  **groupe de consommateurs** lit à son rythme grâce à son **offset** ; dans un groupe, une partition n'est lue
  que par un seul consommateur, ce qui permet la montée en charge. Zookeeper (ou KRaft dans les versions
  récentes) gère les métadonnées du cluster.
- **Kafka Streams** : librairie de traitement de flux en temps réel (filter, map, groupBy, fenêtres de temps,
  count, join…) avec des *state stores* interrogeables (*interactive queries*).
- **Spring Cloud Stream** : abstraction au-dessus du broker. On écrit des `Supplier`, `Consumer` et `Function`
  Java ; le *binder* Kafka les relie aux topics par configuration.

---

## 1. Kafka en local
- Téléchargement de `kafka_2.13-3.9.2.tgz` (dernière version 3.x : Kafka 4 ne fonctionne plus avec Zookeeper).
- `config/zookeeper.properties` (`dataDir`) et `config/server.properties` (`log.dirs`) pointent vers `data/`.

```bat
start-zookeeper.bat   :: bin\windows\zookeeper-server-start.bat config\zookeeper.properties
start-kafka.bat       :: bin\windows\kafka-server-start.bat config\server.properties
```

Deux problèmes de Kafka sous Windows corrigés :
- « La ligne entrée est trop longue » : `kafka-run-class.bat` ajoute les ~130 jars de `libs` un par un dans le
  classpath ; remplacé par le joker `libs\*`.
- `'wmic' n'est pas reconnu` (wmic a été retiré de Windows 11) : `kafka-server-start.bat` l'utilise pour choisir
  la mémoire ; on définit `KAFKA_HEAP_OPTS=-Xmx1G -Xms1G` avant l'appel.

Test (`partie1-kafka-local/test-console.bat`) :
```
kafka-topics.bat --bootstrap-server localhost:9092 --create --topic T1
kafka-console-producer.bat --bootstrap-server localhost:9092 --topic T1
kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic T1 --from-beginning
```
```
Created topic T1.
Topic: T1	TopicId: 6TdrJ5gOTBa2OoheVvPZRQ	PartitionCount: 1	ReplicationFactor: 1
=== kafka-console-consumer : lecture de T1 depuis le debut ===
Bonjour Kafka
Message 2 depuis le producer
Message 3 : test du TP3
Processed a total of 3 messages
```

## 2. Kafka avec Docker
[`partie2-kafka-docker/docker-compose.yml`](partie2-kafka-docker/docker-compose.yml) : conteneurs `zookeeper`
(`confluentinc/cp-zookeeper:7.6.1`) et `broker` (`confluentinc/cp-kafka:7.6.1`), d'après le quickstart Confluent.
Le broker a deux listeners : `broker:29092` pour les conteneurs et `localhost:9093` pour la machine
(9093 car le Kafka local de l'étape 1 occupe déjà 9092).

```bash
docker compose up -d
docker exec broker kafka-topics --bootstrap-server broker:29092 --create --topic T1
docker exec -i broker kafka-console-producer --bootstrap-server broker:29092 --topic T1
docker exec broker kafka-console-consumer --bootstrap-server broker:29092 --topic T1 --from-beginning
```
```
NAME        IMAGE                             STATUS          PORTS
broker      confluentinc/cp-kafka:7.6.1       Up 15 seconds   0.0.0.0:9093->9093/tcp
zookeeper   confluentinc/cp-zookeeper:7.6.1   Up 15 seconds   0.0.0.0:2182->2181/tcp

=== kafka-console-consumer : lecture depuis le debut ===
Bonjour depuis Docker
Message 2
Message 3 : test du TP3
Processed a total of 3 messages
=== Meme test depuis la machine (outils Kafka locaux) via localhost:9093 ===
Message envoye depuis Windows vers le broker Docker
```

## 3. Spring Cloud Stream + Kafka Streams
Spring Boot 3.5.6, Spring Cloud 2025.0.0 (`spring-cloud-stream`, `spring-cloud-stream-binder-kafka`,
`spring-cloud-stream-binder-kafka-streams`), port **8095**, broker `localhost:9092`.

```
GET /publish/{topic}/{name} ──StreamBridge──► T2 ──► pageEventConsumer (affiche l'événement)

pageEventSupplier (toutes les 200 ms) ──► T3 ──► kStreamFunction (Kafka Streams) ──► T4
                                                        │ store "page-count"
                                                        ▼
                         index.html ◄── SSE ── GET /analytics (interactive query, chaque seconde)
```

| Service | Code | Binding |
|---|---|---|
| Producer via RestController | `PageEventRestController.publish` : `streamBridge.send(topic, pageEvent)` | topic choisi dans l'URL |
| Consumer | `Consumer<PageEvent> pageEventConsumer()` | `pageEventConsumer-in-0` → T2 |
| Supplier | `Supplier<PageEvent> pageEventSupplier()`, événement aléatoire (P1/P2, U1/U2, durée) | `pageEventSupplier-out-0` → T3, `poller.fixed-delay=200` |
| Data Analytics (Kafka Streams) | `Function<KStream<String,PageEvent>, KStream<String,Long>> kStreamFunction()` | `kStreamFunction-in-0` → T3, `-out-0` → T4 |
| Application web | `GET /analytics` (Server-Sent Events) + `static/index.html` (Smoothie Charts) | |

Traitement Kafka Streams : `filter(durée > 100 ms)` → `map(clé = nom de la page)` → `groupByKey` →
fenêtres de **5 s** avancées de **1 s** → `count(Materialized.as("page-count"))` → topic T4.
`/analytics` interroge chaque seconde le store `page-count` (`InteractiveQueryService`) et renvoie pour chaque
page la dernière fenêtre terminée, c'est-à-dire le nombre de visites des 5 dernières secondes.

Résultats ([sortie complète](partie3-spring-cloud-stream/resultats/resultat-stream.txt)) :
```
=== GET /publish/T2/P1 (Producer via RestController) ===
{"name":"P1","user":"U2","date":"2026-12-07T00:40:07.989+00:00","duration":7424}
=== Logs du Consumer (topic T2) ===
Consumer T2 -> PageEvent(name=P1, user=U2, date=Mon Dec 07 01:40:07 WEST 2026, duration=7424)
=== GET /analytics (Server-Sent Events) ===
data:{"P1":14,"P2":11}
data:{"P1":13,"P2":11}
=== Topic T3 (Supplier) ===
{"name":"P1","user":"U2","date":"2026-12-07T00:40:17.316+00:00","duration":1146}
{"name":"P2","user":"U1","date":"2026-12-07T00:40:17.730+00:00","duration":6130}
=== Topic T4 (page + fenêtre = nombre de visites) ===
P2 2026-12-07T00:40:15Z -> 2026-12-07T00:40:20Z=14
P2 2026-12-07T00:40:16Z -> 2026-12-07T00:40:21Z=13
```
Le Supplier produit 5 événements par seconde, soit environ 25 par fenêtre de 5 s, ce qu'on retrouve dans P1 + P2.

| | |
|---|---|
| ![](captures/partie3/01-producer-rest-publish-T2-P1.png) Producer REST | ![](captures/partie3/02-analytics-sse-brut.png) Flux SSE `/analytics` |
| ![](captures/partie3/03-application-web-temps-reel.png) Application web temps réel | ![](captures/partie3/04-application-web-temps-reel-10s-plus-tard.png) 10 s plus tard |

Remarque : sous Windows, Kafka Streams affiche `Failed to change permissions for the directory ...` au démarrage
(il essaie de poser des droits POSIX) ; c'est sans effet sur le fonctionnement.

## Lancer le projet
1. `start-zookeeper.bat` puis `start-kafka.bat` (Kafka 3.9.2 décompressé dans `kafka/`, avec les deux correctifs ci-dessus).
2. `cd partie3-spring-cloud-stream && mvn spring-boot:run`
3. http://localhost:8095 (graphique), http://localhost:8095/publish/T2/P1 (producer).
4. Docker : `cd partie2-kafka-docker && docker compose up -d && bash test-console.sh`.
