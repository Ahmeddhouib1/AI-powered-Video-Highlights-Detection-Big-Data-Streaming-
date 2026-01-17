import subprocess
import time

HADOOP_MASTER = "hadoop-master"
PRODUCER_PATH = "/producer.py"
CONSUMER_PATH = "/consumer.py"
SPARK_JOB_PATH = "/video_analysis.py"

def run_cmd(cmd, capture=False):
    """Exécute une commande Docker, affiche et/ou capture la sortie."""
    print(f"\n➡️  {cmd}")
    process = subprocess.Popen(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    lines = []
    for line in process.stdout:
        print(line.strip())
        if capture:
            lines.append(line.strip())
    process.wait()
    return lines if capture else None

def start_producer():
    print("\n📡 Démarrage du producteur Kafka...")
    return subprocess.Popen(f"docker exec {HADOOP_MASTER} python3 {PRODUCER_PATH}", shell=True)

def start_consumer():
    print("\n👂 Démarrage du consommateur Kafka...")
    return subprocess.Popen(f"docker exec {HADOOP_MASTER} python3 {CONSUMER_PATH}", shell=True)

def run_spark_job():
    print("\n⚡ Exécution du job Spark...")
    run_cmd(f"docker exec {HADOOP_MASTER} spark-submit {SPARK_JOB_PATH}")

def show_results():
    print("\n📊 Résultats enregistrés dans HDFS :")

    print("\n=== Actions les plus fréquentes ===")
    lines = run_cmd(f"docker exec {HADOOP_MASTER} hdfs dfs -cat /results/actions_stats/part-*", capture=True)
    for line in lines[:10]:
        print(line)

    print("\n=== Vidéos les plus populaires ===")
    lines = run_cmd(f"docker exec {HADOOP_MASTER} hdfs dfs -cat /results/video_stats/part-*", capture=True)
    for line in lines[:10]:
        print(line)

def main():
    print("\n🚀 Lancement du pipeline complet : Producer → Consumer → Spark → Résultats")

    producer = start_producer()
    consumer = start_consumer()

    print("\n⏳ Attente de la génération de données (20 secondes)...")
    time.sleep(20)

    print("\n🧹 Arrêt du producer et consumer pour exécuter Spark...")
    producer.terminate()
    consumer.terminate()

    run_spark_job()
    show_results()

    print("\n✅ Pipeline exécuté avec succès !")

if __name__ == "__main__":
    main()
