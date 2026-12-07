@echo off
REM Etape 1 : test du broker local avec kafka-console-producer / kafka-console-consumer
set "JAVA_HOME=C:\Program Files\Java\jdk-21.0.9"
set "PATH=%JAVA_HOME%\bin;%PATH%"
set K=%~dp0..\kafka\bin\windows

echo === Creation du topic T1 ===
call %K%\kafka-topics.bat --bootstrap-server localhost:9092 --create --if-not-exists --topic T1 --partitions 1 --replication-factor 1
call %K%\kafka-topics.bat --bootstrap-server localhost:9092 --describe --topic T1

echo.
echo === kafka-console-producer : envoi de 3 messages dans T1 ===
(echo Bonjour Kafka& echo Message 2 depuis le producer& echo Message 3 : test du TP3) | call %K%\kafka-console-producer.bat --bootstrap-server localhost:9092 --topic T1

echo.
echo === kafka-console-consumer : lecture de T1 depuis le debut ===
call %K%\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic T1 --from-beginning --max-messages 3
