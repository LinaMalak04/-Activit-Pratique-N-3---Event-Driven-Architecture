# Activité pratique N°3 : Event Driven Architecture avec Kafka, Spring Cloud Stream et Kafka Streams

```
TP3-Kafka/
├── start-zookeeper.bat / start-kafka.bat    # étape 1 : Kafka 3.9.2 local (Zookeeper 2181, broker 9092)
├── partie1-kafka-local/       test-console.bat + resultat-test-console.txt
└── partie2-kafka-docker/      docker-compose.yml + test-console.sh + resultat-test-console.txt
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

## Lancer
1. `start-zookeeper.bat` puis `start-kafka.bat` (Kafka 3.9.2 décompressé dans `kafka/`, avec les deux correctifs ci-dessus), puis `partie1-kafka-local	est-console.bat`.
2. Docker : `cd partie2-kafka-docker && docker compose up -d && bash test-console.sh`.
