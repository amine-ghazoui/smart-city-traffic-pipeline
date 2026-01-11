#!/bin/bash

echo "🚀 Démarrage du Pipeline Big Data Smart City"
echo "=============================================="

# Couleurs pour les messages
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Fonction pour afficher les messages
log_info() {
    echo -e "${GREEN}✓${NC} $1"
}

log_warning() {
    echo -e "${YELLOW}⚠${NC} $1"
}

log_error() {
    echo -e "${RED}✗${NC} $1"
}

# Vérifier que Docker est installé
if ! command -v docker &> /dev/null; then
    log_error "Docker n'est pas installé. Veuillez installer Docker d'abord."
    exit 1
fi

if ! command -v docker-compose &> /dev/null; then
    log_error "Docker Compose n'est pas installé. Veuillez installer Docker Compose d'abord."
    exit 1
fi

log_info "Docker et Docker Compose sont installés"

# Créer les répertoires nécessaires
log_info "Création des répertoires..."
mkdir -p airflow/dags
mkdir -p logs
mkdir -p grafana/dashboards

# Arrêter les containers existants
log_warning "Arrêt des containers existants..."
docker-compose down

# Nettoyer les volumes (optionnel - décommenter si nécessaire)
# docker volume prune -f

# Construire les images
log_info "Construction des images Docker..."
docker-compose build

# Démarrer l'infrastructure
log_info "Démarrage de l'infrastructure..."
docker-compose up -d zookeeper kafka namenode datanode spark-master spark-worker postgres

# Attendre que les services soient prêts
log_info "Attente du démarrage des services (60 secondes)..."
sleep 60

# Vérifier l'état de Kafka
log_info "Vérification de Kafka..."
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092 > /dev/null 2>&1
if [ $? -eq 0 ]; then
    log_info "Kafka est opérationnel"
else
    log_warning "Kafka n'est pas encore prêt, veuillez attendre..."
fi

# Créer le topic Kafka
log_info "Création du topic Kafka 'traffic-events'..."
docker exec kafka kafka-topics --create \
    --topic traffic-events \
    --bootstrap-server localhost:9092 \
    --partitions 3 \
    --replication-factor 1 \
    --if-not-exists

# Vérifier HDFS
log_info "Vérification de HDFS..."
docker exec namenode hdfs dfs -ls / > /dev/null 2>&1
if [ $? -eq 0 ]; then
    log_info "HDFS est opérationnel"
else
    log_warning "HDFS n'est pas encore prêt"
fi

# Initialiser Airflow
log_info "Démarrage d'Airflow..."
docker-compose up -d airflow-webserver airflow-scheduler

# Créer un utilisateur Airflow
log_info "Création de l'utilisateur Airflow admin..."
sleep 20
docker exec airflow-webserver airflow users create \
    --username admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com \
    --password admin 2>/dev/null || log_warning "Utilisateur déjà existant"

# Démarrer Grafana
log_info "Démarrage de Grafana..."
docker-compose up -d grafana

echo ""
echo "=============================================="
log_info "Infrastructure démarrée avec succès!"
echo "=============================================="
echo ""
echo "📊 INTERFACES DISPONIBLES:"
echo ""
echo "  • Kafka UI:        http://localhost:9092"
echo "  • HDFS NameNode:   http://localhost:9870"
echo "  • Spark Master:    http://localhost:8080"
echo "  • Airflow:         http://localhost:8081"
echo "    └─ Login: admin / admin"
echo "  • Grafana:         http://localhost:3000"
echo "    └─ Login: admin / admin"
echo ""
echo "=============================================="
echo ""
echo "🔧 PROCHAINES ÉTAPES:"
echo ""
echo "1. Démarrer le générateur de données:"
echo "   docker-compose up -d data-generator"
echo ""
echo "2. Démarrer le consumer Kafka->HDFS:"
echo "   docker-compose up -d kafka-consumer"
echo ""
echo "3. Lancer le traitement Spark (après 5 min de collecte):"
echo "   docker exec spark-master spark-submit \\"
echo "     --master spark://spark-master:7077 \\"
echo "     /app/processing.py"
echo ""
echo "4. Surveiller les logs:"
echo "   docker-compose logs -f [service-name]"
echo ""
echo "=============================================="