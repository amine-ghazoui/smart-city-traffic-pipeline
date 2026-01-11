#!/bin/bash

# Script de vérification de santé de tous les services

echo "🏥 Vérification de santé du pipeline Smart City..."
echo ""

# Fonction pour vérifier un service
check_service() {
    local service_name=$1
    local check_command=$2
    
    echo -n "Vérification de $service_name... "
    if eval $check_command > /dev/null 2>&1; then
        echo "✅ OK"
        return 0
    else
        echo "❌ ERREUR"
        return 1
    fi
}

# Compteur d'erreurs
errors=0

# Vérifier Zookeeper
check_service "Zookeeper" "docker exec zookeeper echo 'ruok' | nc localhost 2181"
((errors+=$?))

# Vérifier Kafka
check_service "Kafka" "docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092"
((errors+=$?))

# Vérifier HDFS NameNode
check_service "HDFS NameNode" "curl -s http://localhost:9870 > /dev/null"
((errors+=$?))

# Vérifier HDFS DataNode
check_service "HDFS DataNode" "docker exec datanode hdfs dfsadmin -report"
((errors+=$?))

# Vérifier Spark Master
check_service "Spark Master" "curl -s http://localhost:8080 > /dev/null"
((errors+=$?))

# Vérifier Airflow Webserver
check_service "Airflow Webserver" "curl -s http://localhost:8081/health > /dev/null"
((errors+=$?))

# Vérifier Grafana
check_service "Grafana" "curl -s http://localhost:3000/api/health > /dev/null"
((errors+=$?))

# Vérifier PostgreSQL
check_service "PostgreSQL (Airflow)" "docker exec postgres pg_isready -U airflow"
((errors+=$?))

echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

# Vérifier les conteneurs en cours d'exécution
echo ""
echo "📦 Conteneurs actifs:"
docker-compose ps --format "table {{.Name}}\t{{.Status}}"

echo ""
echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"

# Résumé
if [ $errors -eq 0 ]; then
    echo ""
    echo "✅ Tous les services sont opérationnels!"
    exit 0
else
    echo ""
    echo "⚠️  $errors service(s) en erreur détecté(s)"
    exit 1
fi
