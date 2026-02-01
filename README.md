# Spark Structured Streaming – Fichiers & Kafka

## Arborescence
```
.
├── data/
│   ├── input/              # Dépôt des fichiers CSV (Partie 1)
│   └── producer/           # Fichier CSV source pour le producer Kafka
├── report/
│   └── rapport.md          # Rapport académique (≤ 5 pages)
├── src/
│   ├── file_streaming.py   # Streaming fichiers CSV
│   ├── kafka_producer.py   # Producer Kafka (Python)
│   └── kafka_streaming.py  # Streaming Kafka
├── docker-compose.yml
└── README.md
```

## Lancer l'infrastructure
```bash
docker-compose up -d
```

## Partie 1 – File Streaming
```bash
docker-compose exec spark-master spark-submit /opt/spark/src/file_streaming.py
```
Déposer un CSV dans `data/input/`.

## Partie 2 – Kafka Streaming
Créer le topic :
```bash
docker-compose exec kafka kafka-topics.sh --create --topic sensor-temperatures --bootstrap-server kafka:9092 --partitions 1 --replication-factor 1
```
Lancer Spark :
```bash
docker-compose exec spark-master spark-submit /opt/spark/src/kafka_streaming.py
```
Lancer le producer :
```bash
docker-compose up producer
```
