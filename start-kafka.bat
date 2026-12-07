@echo off
REM Etape 1 : demarrer le serveur Kafka (port 9092), apres Zookeeper
set "JAVA_HOME=C:\Program Files\Java\jdk-21.0.9"
set "PATH=%JAVA_HOME%\bin;%PATH%"
REM wmic n'existe plus sous Windows 11 : on fixe la memoire nous-memes
set KAFKA_HEAP_OPTS=-Xmx1G -Xms1G
cd /d "%~dp0kafka"
call bin\windows\kafka-server-start.bat config\server.properties
