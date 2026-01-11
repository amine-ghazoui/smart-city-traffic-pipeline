# 🏙️ Smart City Traffic - Pipeline Big Data

## 📋 Vue d'Ensemble

Pipeline Big Data end-to-end pour l'analyse du trafic urbain et la mobilité intelligente dans le cadre d'une Smart City. Ce projet implémente une architecture complète de collecte, traitement et visualisation de données de trafic en temps réel.

## ✨ Fonctionnalités

- **Génération de données réalistes** : Simulation de 50 capteurs sur 100 routes avec patterns temporels
- **Ingestion temps réel** : Apache Kafka avec partitionnement par zone (6 partitions)
- **Stockage distribué** : HDFS avec organisation par date et zone
- **Traitement Big Data** : Apache Spark avec optimisations (caching, repartitioning)
- **Zone Analytics** : Données au format Parquet optimisé
- **Visualisation** : 2 dashboards Grafana complets
- **Orchestration** : Apache Airflow avec DAG automatisé
- **Qualité des données** : Validation et nettoyage automatique

## 🏗️ Architecture

```
Capteurs IoT (Simulés)
    ↓
Apache Kafka (6 partitions par zone)
    ↓
HDFS Raw Zone (/data/raw/traffic/date=*/zone=*)
    ↓
Apache Spark (Processing + Quality Check)
    ↓
HDFS Processed + Analytics (/data/processed, /data/analytics)
    ↓
Grafana Dashboards
    ↑
Apache Airflow (Orchestration)
```

## 🚀 Démarrage Rapide

### Prérequis

- Docker & Docker Compose
- 8 GB RAM minimum
- 20 GB espace disque

### Installation

```bash
# Cloner le projet
git clone <repo-url>
cd smart-city-traffic

# Démarrage rapide
make quick

# OU démarrage manuel
make install
make start
```

### Accès aux Interfaces

| Service | URL | Credentials |
|---------|-----|-------------|
| HDFS NameNode | http://localhost:9870 | - |
| Spark Master | http://localhost:8080 | - |
| Airflow | http://localhost:8081 | admin/admin |
| Grafana | http://localhost:3000 | admin/admin |

## 📊 Utilisation

### 1. Démarrer la collecte de données

```bash
make collect-start
```

Attendez 5 minutes pour accumuler des données.

### 2. Lancer le traitement Spark

```bash
make spark-run
```

### 3. Analyser les résultats

```bash
python scripts/analyze_results.py
```

### 4. Visualiser dans Grafana

```bash
make ui-grafana
```

Dashboards disponibles :
- **Traffic Overview** : Vue d'ensemble du trafic en temps réel
- **Congestion Analysis** : Analyse détaillée des congestions

## 🔧 Configuration

### Générateur de Données

Configuration dans `data-generator/config.json` :

- **Kafka** : 6 partitions, compression snappy
- **Génération** : 50 capteurs, 100 routes, 8 zones
- **Simulation** : Rush hours, weekend patterns, événements spéciaux (accidents, travaux)

### Optimisations Kafka

- **Partitions** : 6 (partitionnement par zone)
- **Compression** : Snappy
- **Rétention** : 24 heures
- **Batch size** : 50 KB

### Optimisations Spark

- **Caching** : DataFrame principal mis en cache
- **Repartitioning** : 6 partitions par zone
- **Memory** : 2G par worker
- **Cores** : 2 par worker

## 📈 KPIs Calculés

### Par Zone
- Trafic moyen (nombre de véhicules)
- Vitesse moyenne
- Taux d'occupation
- Niveau de congestion (Faible/Modéré/Élevé)

### Par Route
- Vitesse moyenne par type de route
- Taux d'occupation moyen
- Nombre de mesures

### Congestion
- Zones congestionnées (occupancy > 70% OU vitesse < 30 km/h)
- Patterns horaires
- Impact par type de route

## 🛠️ Scripts Utilitaires

```bash
# Vérifier la santé de tous les services
./scripts/check_health.sh

# Initialiser les topics Kafka
./scripts/init_kafka_topics.sh

# Analyser les résultats HDFS
python scripts/analyze_results.py

# Sauvegarder les données
./scripts/backup_data.sh
```

## 📁 Structure des Données

### Raw Zone
```
/data/raw/traffic/
  ├── date=2026-01-10/
  │   ├── zone=Centre-Ville/
  │   │   └── traffic_*.json
  │   └── zone=Quartier_Nord/
  │       └── traffic_*.json
```

### Processed Zone
```
/data/processed/traffic/
  ├── zone_statistics/
  ├── road_statistics/
  ├── congested_zones/
  └── hourly_patterns/
```

### Analytics Zone (Parquet)
```
/data/analytics/traffic/
  ├── events/
  │   ├── zone=Centre-Ville/
  │   └── zone=Quartier_Nord/
  ├── zone_aggregates/
  └── road_aggregates/
```

## 🔍 Validation de Qualité

Le module de data quality vérifie :
- ✅ Valeurs nulles
- ✅ Vitesses aberrantes (< 0 ou > 200 km/h)
- ✅ Taux d'occupation invalides (< 0 ou > 100%)
- ✅ Nombre de véhicules négatif

Taux de qualité attendu : **> 99%**

## 📊 Performances

- **Génération** : ~5,000 événements/minute
- **Latence Kafka** : < 100ms
- **Traitement Spark** : < 5 min pour 10k événements
- **Batch Consumer** : 500 événements par batch

## 🎯 Commandes Make Utiles

```bash
make help              # Afficher l'aide
make status            # État des services
make logs              # Logs de tous les services
make logs-generator    # Logs du générateur
make logs-spark        # Logs Spark
make kafka-topics      # Lister les topics Kafka
make kafka-consume     # Consommer des messages (test)
make hdfs-list         # Lister les fichiers HDFS
make spark-run         # Lancer le traitement Spark
make airflow-trigger   # Déclencher le DAG Airflow
make clean             # Nettoyer complètement (⚠️ supprime les données)
make stats             # Statistiques Docker
```

## 🔄 Pipeline Airflow

Le DAG `traffic_data_pipeline` s'exécute toutes les heures et comprend :

1. **check_data_availability** : Vérifie les données dans HDFS
2. **spark_processing** : Lance le traitement Spark
3. **validate_processed_data** : Valide les résultats
4. **generate_report** : Génère un rapport
5. **cleanup_old_data** : Nettoyage (optionnel)

## 🐛 Dépannage

### Les services ne démarrent pas
```bash
make stop
make clean
make start
```

### Pas de données dans HDFS
```bash
# Vérifier le générateur
make logs-generator

# Vérifier Kafka
make kafka-topics
make kafka-consume
```

### Erreur Spark
```bash
# Vérifier les logs
make logs-spark

# Vérifier HDFS
make hdfs-list
```

## 📝 Événements Spéciaux Simulés

- **Accidents** : Probabilité 1% - Réduit vitesse de 80%, augmente congestion
- **Travaux** : Probabilité 0.5% - Réduit vitesse de 40%, augmente congestion
- **Rush Hours** : 7h-9h et 17h-19h - Multiplie le trafic par 2
- **Weekend** : Réduit le trafic de 30%
- **Nuit** : 22h-6h - Réduit le trafic de 70%

## 🎓 Conformité au Devoir

### ✅ Étape 1 - Collecte
- Générateur Python avec valeurs réalistes
- Patterns temporels (rush hours, weekend)
- Événements spéciaux (accidents, travaux)
- Configuration complète dans `config.json`

### ✅ Étape 2 - Ingestion
- Kafka avec topic `traffic-events`
- 6 partitions avec partitionnement par zone
- Compression snappy
- Producer optimisé

### ✅ Étape 3 - Stockage Raw
- HDFS avec structure `/data/raw/traffic/date=*/zone=*`
- Consumer avec batch de 500 événements
- Retry logic robuste

### ✅ Étape 4 - Traitement
- Spark avec calcul de tous les KPIs
- Caching et repartitioning optimisés
- Data quality validation

### ✅ Étape 5 - Analytics Zone
- Format Parquet partitionné par zone
- Métriques enrichies (is_congested, traffic_density)
- Stockage dans `/data/analytics/traffic`

### ✅ Étape 6 - Visualisation
- 2 dashboards Grafana complets
- KPIs temps réel
- Alertes de congestion

### ✅ Étape 7 - Orchestration
- DAG Airflow avec 5 tâches
- Exécution horaire
- Validation et reporting

## 📦 Technologies Utilisées

- **Apache Kafka** 7.4.0 - Streaming
- **Apache Hadoop** 3.2.1 - Stockage distribué
- **Apache Spark** 3.4.0 - Traitement Big Data
- **Apache Airflow** 2.x - Orchestration
- **Grafana** Latest - Visualisation
- **PostgreSQL** 13 - Métadonnées Airflow
- **Python** 3.x - Scripts et processing
- **Docker** - Containerisation

## 👥 Auteur

Projet Big Data - Smart City Traffic Analysis

## 📄 Licence

Projet académique
