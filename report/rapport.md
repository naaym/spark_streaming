# Rapport – Spark Structured Streaming (Fichiers + Kafka)

## 1. Objectifs pédagogiques
Ce TP vise à mettre en œuvre deux modes d’ingestion temps réel avec **Spark Structured Streaming** :
1) **Fichiers CSV** déposés dans un dossier.
2) **Flux Kafka** (producer → Kafka → Spark → console).

L’objectif est de calculer la **température moyenne** à partir des mesures IoT.

---

## 2. Architecture générale
### Partie 1 – File Streaming
**Capteurs → dépôt de fichiers CSV → Spark Structured Streaming → Console**

### Partie 2 – Kafka Streaming
**Producer Python → Kafka → Spark Structured Streaming → Console**

Dans les deux cas, Spark applique un schéma explicite et calcule une moyenne de température.

---

## 3. Spark Structured Streaming (principes)
Spark Structured Streaming est un moteur de streaming **déclaratif** :
- On écrit des transformations comme en batch (DataFrame API).
- Spark exécute en **micro-batches** et gère la tolérance aux pannes via les **checkpoints**.

**Avantages** :
- API unifiée batch/streaming.
- Gestion native des fenêtres temporelles.
- Connecteurs standard (fichiers, Kafka, etc.).

---

## 4. Partie 1 – Streaming depuis fichiers
### Fonctionnement
- Spark surveille un dossier de dépôt.
- Chaque fichier CSV est lu **une seule fois** (option `maxFilesPerTrigger` + archive des fichiers traités).
- La moyenne des températures est calculée et affichée.

### Points clés
- **Schéma explicite** (sensor_id, timestamp, temperature).
- Mode **micro-batch**.
- **Archivage** des fichiers lus pour éviter la relecture.

---

## 5. Partie 2 – Streaming Kafka
### Fonctionnement
1. Un **producer Python** lit un CSV et envoie chaque ligne dans un topic Kafka.
2. Spark consomme le topic, parse les messages JSON.
3. Calcul d’une moyenne **par fenêtre temporelle** (1 minute).

### Points clés
- Kafka permet une ingestion continue en **temps réel**.
- Spark applique un schéma sur le JSON.
- Calcul **windowed** pour des métriques dynamiques.

---

## 6. Comparaison File Streaming vs Kafka Streaming
| Critère | File Streaming | Kafka Streaming |
|--------|----------------|----------------|
| Latence | Plus élevée (dépend dépôt fichier) | Faible (temps réel) |
| Scalabilité | Moyenne | Excellente (partitionnement Kafka) |
| Cas d’usage | Batch incrémental, logs | IoT temps réel, monitoring |
| Fiabilité | Basée sur fichiers | Haute (réplication Kafka) |

---

## 7. Guide d’exécution (résumé)
### Lancer l’infrastructure
```bash
docker-compose up -d
```

### Partie 1 – File Streaming
1. Lancer Spark :
```bash
docker-compose exec spark-master spark-submit /opt/spark/src/file_streaming.py
```
2. Déposer un fichier CSV dans `data/input/`.

### Partie 2 – Kafka Streaming
1. Créer le topic :
```bash
docker-compose exec kafka kafka-topics.sh --create --topic sensor-temperatures --bootstrap-server kafka:9092 --partitions 1 --replication-factor 1
```
2. Lancer Spark :
```bash
docker-compose exec spark-master spark-submit /opt/spark/src/kafka_streaming.py
```
3. Lancer le producer :
```bash
docker-compose up producer
```

---

## 8. Conclusion
Ce projet illustre deux approches complémentaires :
- **File Streaming** : simple et adapté à des flux discrets.
- **Kafka Streaming** : temps réel, scalable, et industriel.

Pour un contexte IoT temps réel, Kafka est généralement plus approprié.
