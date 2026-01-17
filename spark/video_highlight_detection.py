# video_highlight_detection.py
# Compatible PySpark 2.x et Python 3.5
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Paths (HDFS)
INPUT_PATH = "/data/csv/interactions.csv"
OUTPUT_HIGHLIGHTS = "/results/highlights"
OUTPUT_STATS = "/results/interaction_stats"

spark = SparkSession.builder.appName("VideoHighlightsDetection").getOrCreate()

print("=== Starting highlights detection ===")

# Read interactions CSV (header expected)
try:
    df = spark.read.option("header", True).csv(INPUT_PATH)
except Exception as e:
    print("ERROR: cannot read", INPUT_PATH, str(e))
    spark.stop()
    sys.exit(1)

# Clean basic fields: trim, lower for event_type
df = (df.withColumn("video_id", F.trim(F.col("video_id")))
        .withColumn("event_type", F.lower(F.trim(F.col("event_type"))))
        .withColumn("user_id", F.trim(F.col("user_id"))))

# Show sample
print("=== Sample rows ===")
df.show(5)

# Map event_type -> score (tune these weights as needed)
score_expr = (F.when(F.col("event_type") == "like", 3)
                .when(F.col("event_type") == "rewind", 2)
                .when(F.col("event_type") == "pause", 1)
                .when(F.col("event_type") == "skip", -2)
                .otherwise(0))

df = df.withColumn("score", score_expr)

# If your video_id already corresponds to a frame/segment, aggregate by video_id.
# If you have a column with time-in-video (e.g. video_pos_seconds), prefer bucketing by time windows.
agg_by_segment = (df.groupBy("video_id")
                    .agg(F.count("*").alias("interactions"),
                         F.sum("score").alias("interest_score"))
                    .orderBy(F.desc("interest_score")))

print("=== Top 20 segments by interest_score ===")
agg_by_segment.show(20, False)

# Save results to HDFS (one csv file per result collection)
agg_by_segment.coalesce(1).write.mode("overwrite").option("header", True).csv(OUTPUT_HIGHLIGHTS)
df.groupBy("event_type").count().coalesce(1).write.mode("overwrite").option("header", True).csv(OUTPUT_STATS)

print("Saved highlights to", OUTPUT_HIGHLIGHTS)
print("Saved interaction stats to", OUTPUT_STATS)

spark.stop()
print("=== Done ===")
