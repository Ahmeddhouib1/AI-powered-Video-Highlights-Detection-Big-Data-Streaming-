@echo off
title 🚀 Pipeline Big Data - Analyse Vidéo en Streaming
chcp 65001 >nul
echo ===============================================
echo     LANCEMENT AUTOMATIQUE DU PIPELINE KAFKA / SPARK / HADOOP
echo ===============================================
echo.

REM --- Vérifier que Docker Desktop tourne ---
echo 🐋 Vérification de Docker...
docker info >nul 2>&1
if errorlevel 1 (
    echo ❌ Docker n'est pas démarré !
    echo 👉 Lance Docker Desktop, attends quelques secondes, puis relance ce script.
    pause
    exit /b
)

REM --- Vérifier si le conteneur existe ---
for /f "tokens=*" %%i in ('docker ps -a -q -f "name=hadoop-master"') do set CONTAINER=%%i
if "%CONTAINER%"=="" (
    echo ❌ Aucun conteneur "hadoop-master" trouvé !
    echo 👉 Vérifie le nom exact avec : docker ps -a
    pause
    exit /b
)

REM --- Démarrer le conteneur s'il est arrêté ---
for /f "tokens=*" %%i in ('docker ps -q -f "name=hadoop-master"') do set RUNNING=%%i
if "%RUNNING%"=="" (
    echo ▶️ Démarrage du conteneur hadoop-master...
    docker start hadoop-master >nul
    timeout /t 10 >nul
) else (
    echo ✅ Le conteneur hadoop-master est déjà en cours d'exécution.
)

REM --- Lancer Hadoop ---
echo 🐘 Lancement des services Hadoop...
docker exec -d hadoop-master /root/start-hadoop.sh
timeout /t 10 >nul

REM --- Lancer Kafka et Zookeeper ---
echo ⚙️ Démarrage de Zookeeper et Kafka...
docker exec -d hadoop-master bash -c "/root/start-kafka-zookeeper.sh"
timeout /t 10 >nul

REM --- Créer le topic si nécessaire ---
docker exec hadoop-master kafka-topics.sh --list --zookeeper localhost:2181 | findstr "video-stream" >nul
if errorlevel 1 (
    echo 📦 Création du topic 'video-stream'...
    docker exec hadoop-master kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic video-stream
)

REM --- Lancer le job Spark Streaming ---
echo 🔥 Lancement du job Spark Streaming...
docker exec -d hadoop-master bash -c "spark-submit /root/Analyse_Video_Streaming/spark/stream_video_analysis.py"

echo.
echo ✅ PIPELINE BIG DATA LANCÉ AVEC SUCCÈS !
echo.
echo 💡 Pour suivre les logs : docker logs -f hadoop-master
pause
