#!/bin/bash

echo "🧪 Test du Pipeline Big Data Smart City"
echo "========================================"

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

PASSED=0
FAILED=0

test_service() {
    local service=$1
    local test_command=$2
    
    echo -n "Testing $service... "
    if eval "$test_command" > /dev/null 2>&1; then
        echo -e "${GREEN}✓ PASS${NC}"
        ((PASSED++))
        return 0
    else
        echo -e "${RED}✗ FAIL${NC}"
        ((FAILED++))
        return 1
    fi
}

echo ""
echo "1️⃣  Tests d'Infrastructure"
echo "─────────────────────────"

test_service "Zookeeper" "docker exec zookeeper nc -z localhost 2181"
test_service "Kafka" "docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092"
test_service "HDFS NameNode" "docker exec namenode hdfs dfs -ls /"
test_service "Spark Master" "curl -s http://localhost:8080 | grep -q 'Spark Master'"
test_service "Airflow" "curl -s http://localhost:8081 | grep -q 'Airflow'"
test_service "Grafana" "curl -s http://localhost:3000 | grep -q 'Grafana'"

echo ""
echo "2️⃣  Tests de Données"
echo "─────────────────────────"

# Vérifier que le topic existe
test_service "Kafka Topic" "docker exec kafka kafka-topics --list --bootstrap-server localhost:9092 | grep -q 'traffic-events'"

# Vérifier qu'il y a des messages dans Kafka
echo -n "Testing Kafka Messages... "
MSG_COUNT=$(docker exec kafka kafka-run-class kafka.tools.GetOffsetShell \
    --broker-list localhost:9092 \
    --topic traffic-events \
    --time -1 2>/dev/null | awk -F':' '{sum += $3} END {print sum}')

if [ "$MSG_COUNT" -gt 0 ]; then
    echo -e "${GREEN}✓ PASS${NC} ($MSG_COUNT messages)"
    ((PASSED++))
else
    echo -e "${YELLOW}⚠ WARNING${NC} (No messages yet)"
fi

# Vérifier les données dans HDFS
echo -n "Testing HDFS Raw Data... "
if docker exec namenode hdfs dfs -ls -R /data/raw/traffic 2>/dev/null | grep -q ".json"; then
    echo -e "${GREEN}✓ PASS${NC}"
    ((PASSED++))
else
    echo -e "${YELLOW}⚠ WARNING${NC} (No data yet)"
fi

echo ""
echo "3️⃣  Tests des Services"
echo "─────────────────────────"

# Vérifier que les containers tournent
SERVICES=("zookeeper" "kafka" "namenode" "datanode" "spark-master" "spark-worker" "postgres" "airflow-webserver" "airflow-scheduler" "grafana")

for service in "${SERVICES[@]}"; do
    echo -n "Testing container $service... "
    if docker ps --format '{{.Names}}' | grep -q "^${service}$"; then
        echo -e "${GREEN}✓ RUNNING${NC}"
        ((PASSED++))
    else
        echo -e "${RED}✗ STOPPED${NC}"
        ((FAILED++))
    fi
done

echo ""
echo "4️⃣  Tests de Connectivité"
echo "─────────────────────────"

# Test connexion Kafka depuis generator
test_service "Generator->Kafka" "docker exec data-generator nc -z kafka 29092" || true

# Test connexion Consumer->HDFS
test_service "Consumer->HDFS" "docker exec kafka-consumer nc -z namenode 9870" || true

echo ""
echo "========================================"
echo "📊 RÉSULTATS DES TESTS"
echo "========================================"
echo -e "${GREEN}Passed: $PASSED${NC}"
echo -e "${RED}Failed: $FAILED${NC}"
echo ""

if [ $FAILED -eq 0 ]; then
    echo -e "${GREEN}✅ Tous les tests sont passés!${NC}"
    echo ""
    echo "🎉 Votre pipeline est prêt!"
    echo ""
    echo "Prochaines étapes:"
    echo "1. Vérifiez les données: docker exec namenode hdfs dfs -ls -R /data/raw/traffic"
    echo "2. Lancez le traitement Spark après 5 minutes de collecte"
    echo "3. Consultez les résultats dans Grafana: http://localhost:3000"
    exit 0
else
    echo -e "${RED}❌ Certains tests ont échoué${NC}"
    echo ""
    echo "Vérifiez les logs:"
    echo "docker-compose logs [service-name]"
    exit 1
fi