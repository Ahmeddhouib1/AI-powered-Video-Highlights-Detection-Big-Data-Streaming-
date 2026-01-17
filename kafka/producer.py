from kafka import KafkaProducer
import json, time, csv

# Configuration du producteur Kafka
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Producteur Kafka demarre vers 'video-stream'...")

# Lire les données depuis le CSV
csv_file = '/data/csv/interactions.csv'

try:
    with open(csv_file, 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            # Envoi de chaque ligne du CSV comme message Kafka
            producer.send('video-stream', value=row)
            print("Envoye :", row)
            time.sleep(1)  # délai pour simuler un flux temps réel
except KeyboardInterrupt:
    print("\nProducteur arrete manuellement.")
except Exception as e:
    print("Erreur :", e)
finally:
    producer.close()
