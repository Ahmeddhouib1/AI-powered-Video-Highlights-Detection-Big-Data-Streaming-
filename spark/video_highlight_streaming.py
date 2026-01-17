from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, expr, to_json, struct, window, sum as spark_sum
)
from pyspark.sql.types import StructType, StructField, StringType

# ------------------------------
# 1. Créer la session Spark
# ------------------------------
spark = SparkSession.builder \
    .appName("KafkaVideoStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("INFO")

# ------------------------------
# 2. Définir le schéma JSON
# ------------------------------
json_schema = StructType([
    StructField("video_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("event_type", StringType(), True),  # like, view, comment, etc.
    StructField("event_time", StringType(), True)   # format ISO
])

# ------------------------------
# 3. Lecture du flux depuis Kafka
# ------------------------------
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "hadoop-master:9092") \
    .option("subscribe", "video-stream") \
    .option("startingOffsets", "latest") \
    .load()

# Convertir les messages Kafka en JSON
raw_df = kafka_df.selectExpr("CAST(value AS STRING) as json_str")

# ------------------------------
# 4. Parser le JSON reçu
# ------------------------------
events_df = raw_df.select(from_json(col("json_str"), json_schema).alias("data")).select("data.*")

# Convertir le champ `event_time` en timestamp
events_df = events_df.withColumn("event_time", to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ss"))

# ------------------------------
# 5. Ajouter un score d'intérêt simulé
# ------------------------------
events_df = events_df.withColumn(
    "interest_score",
    expr("""
        CASE
            WHEN event_type = 'like' THEN 3
            WHEN event_type = 'comment' THEN 5
            WHEN event_type = 'view' THEN 1
            ELSE 0
        END
    """)
)

# ------------------------------
# 6. Agrégation par vidéo (fenêtre + watermark)
# ------------------------------
highlights_df = events_df.withWatermark("event_time", "1 minute") \
    .groupBy(
        window(col("event_time"), "1 minute"),
        col("video_id")
    ) \
    .agg(spark_sum("interest_score").alias("interest_score"))

# ------------------------------
# 7. Écriture des résultats vers Kafka + HDFS
# ------------------------------

# 🔹 (A) Sortie Kafka — pour le dashboard
kafka_output = highlights_df \
    .selectExpr(
        "CAST(video_id AS STRING) AS key",
        "to_json(struct(video_id, interest_score)) AS value"
    ) \
    .writeStream \
    .outputMode("append") \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "hadoop-master:9092") \
    .option("topic", "video_highlights") \
    .option("checkpointLocation", "/tmp/checkpoints_kafka_highlights") \
    .start()

# 🔹 (B) Sortie HDFS — stockage permanent
hdfs_output = highlights_df \
    .writeStream \
    .outputMode("append") \
    .format("parquet") \
    .option("path", "/results/highlights_streaming") \
    .option("checkpointLocation", "/tmp/checkpoints_hdfs_highlights") \
    .start()

# ------------------------------
# 8. Attente de terminaison
# ------------------------------
kafka_output.awaitTermination()
hdfs_output.awaitTermination()
