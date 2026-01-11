#!/bin/bash

# Script d'initialisation des topics Kafka avec configuration optimale

echo "🔧 Initialisation des topics Kafka..."

# Attendre que Kafka soit prêt
echo "⏳ Attente de Kafka..."
sleep 10

# Créer le topic traffic-events avec 6 partitions
docker exec kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic traffic-events \
  --partitions 6 \
  --replication-factor 1 \
  --config compression.type=snappy \
  --config retention.ms=86400000 \
  --if-not-exists

# Vérifier la création
echo ""
echo "📋 Topics Kafka créés:"
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

echo ""
echo "📊 Détails du topic traffic-events:"
docker exec kafka kafka-topics --describe \
  --bootstrap-server localhost:9092 \
  --topic traffic-events

echo ""
echo "✅ Initialisation terminée!"
