import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, desc

# Configuration Spark pour Python3
os.environ['PYSPARK_PYTHON'] = 'python3'
os.environ['PYSPARK_DRIVER_PYTHON'] = 'python3'

# Création de la session Spark
spark = SparkSession.builder \
    .appName("VideoInteractionsAnalysis") \
    .getOrCreate()

print("=== Demarrage de l'analyse des donnees ===")

# Charger les donnees d'interactions
df = spark.read.option("header", True).csv("/data/csv/interactions.csv")

print("=== Apercu des donnees ===")
df.show(5)

print("Colonnes disponibles :", df.columns)

# Statistiques par type d'evenement
print("=== Statistiques par type d'evenement ===")
action_stats = df.groupBy("event_type").agg(count("*").alias("nombre")).orderBy(desc("nombre"))
action_stats.show()

# Statistiques par video
print("=== Videos les plus populaires ===")
video_stats = df.groupBy("video_id").agg(count("*").alias("interactions")).orderBy(desc("interactions"))
video_stats.show()

# Sauvegarde des resultats
print("=== Sauvegarde des resultats dans /results ===")
action_stats.coalesce(1).write.mode("overwrite").option("header", True).csv("/results/actions_stats")
video_stats.coalesce(1).write.mode("overwrite").option("header", True).csv("/results/video_stats")

print("=== Analyse terminee avec succes ===")

spark.stop()
