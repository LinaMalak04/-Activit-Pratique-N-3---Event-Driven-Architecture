#!/usr/bin/env bash
# Etape 2 : test du broker Docker avec kafka-console-producer / kafka-console-consumer (dans le conteneur)
echo "=== Creation du topic T1 dans le broker Docker ==="
docker exec broker kafka-topics --bootstrap-server broker:29092 --create --if-not-exists --topic T1 --partitions 1 --replication-factor 1
docker exec broker kafka-topics --bootstrap-server broker:29092 --describe --topic T1

echo
echo "=== kafka-console-producer : envoi de 3 messages ==="
printf "Bonjour depuis Docker\nMessage 2\nMessage 3 : test du TP3\n" |
  docker exec -i broker kafka-console-producer --bootstrap-server broker:29092 --topic T1
echo "(3 messages envoyes)"

echo
echo "=== kafka-console-consumer : lecture depuis le debut ==="
docker exec broker kafka-console-consumer --bootstrap-server broker:29092 --topic T1 --from-beginning --max-messages 3

echo
echo "=== Meme test depuis la machine (outils Kafka locaux) via localhost:9093 ==="
echo "Message envoye depuis Windows vers le broker Docker" |
  cmd //c "..\\kafka\\bin\\windows\\kafka-console-producer.bat --bootstrap-server localhost:9093 --topic T1" 2>/dev/null
docker exec broker kafka-console-consumer --bootstrap-server broker:29092 --topic T1 --from-beginning --max-messages 4 2>&1 | tail -2
