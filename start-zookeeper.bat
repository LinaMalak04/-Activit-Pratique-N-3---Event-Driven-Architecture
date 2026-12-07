@echo off
REM Etape 1 : demarrer Zookeeper (port 2181)
set "JAVA_HOME=C:\Program Files\Java\jdk-21.0.9"
set "PATH=%JAVA_HOME%\bin;%PATH%"
cd /d "%~dp0kafka"
call bin\windows\zookeeper-server-start.bat config\zookeeper.properties
