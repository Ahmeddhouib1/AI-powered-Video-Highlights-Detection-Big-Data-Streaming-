# kafka/producer_real_time.py
from kafka import KafkaProducer
import json, time, random
from datetime import datetime

# ===============================
# Configuration Kafka (Cluster Docker)
# ===============================
KAFKA_BROKER = "hadoop-master:9092"   # ← IMPORTANT: broker inside Docker network
TOPIC = "video-stream"

# Initialisation du producteur
producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    retries=5
)

video_ids = ["video_1", "video_2", "video_3"]
user_ids = ["user_a", "user_b", "user_c"]
event_types = ["like", "comment", "view", "share", "pause", "rewind", "skip"]

print(f"=== ✅ Producteur Kafka connecté à {KAFKA_BROKER}, topic '{TOPIC}' ===")
print("Envoi d'événements simulés en continu... (Ctrl+C pour arrêter)\n")

try:
    while True:
        event = {
            "video_id": random.choice(video_ids),
            "user_id": random.choice(user_ids),
            "event_type": random.choice(event_types),
            "event_time": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S")
        }
        producer.send(TOPIC, value=event)
        print("📤 Message envoyé :", event)
        time.sleep(1.5)  # fréquence d’envoi simulée
except KeyboardInterrupt:
    print("\n🛑 Producteur arrêté manuellement.")
except Exception as e:
    print(f"❌ Erreur du producteur : {e}")
finally:
    producer.flush()
    producer.close()

