from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'video-stream',
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='video-consumer-group'
)

print("Consumer Kafka demarre sur le topic 'video-stream'...")

try:
    for message in consumer:
        data = message.value
        print("Recu :", data)
except KeyboardInterrupt:
    print("\nConsumer arrete.")
finally:
    consumer.close()
