.PHONY: help install start stop restart status logs clean test analyze spark-run airflow-trigger

# Couleurs pour l'affichage
GREEN  := \033[0;32m
YELLOW := \033[1;33m
RED    := \033[0;31m
NC     := \033[0m # No Color

help: ## Affiche cette aide
	@echo "$(GREEN)Pipeline Big Data Smart City - Commandes Disponibles$(NC)"
	@echo ""
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  $(YELLOW)%-20s$(NC) %s\n", $$1, $$2}'
	@echo ""

install: ## Installation et préparation initiale
	@echo "$(GREEN)📦 Installation du projet...$(NC)"
	@mkdir -p data-generator kafka-consumer spark-processing airflow/dags logs grafana/dashboards
	@chmod +x start.sh test_pipeline.sh
	@echo "$(GREEN)✓ Structure créée$(NC)"

start: ## Démarrer tout le pipeline
	@echo "$(GREEN)🚀 Démarrage du pipeline...$(NC)"
	@./start.sh

stop: ## Arrêter tous les services
	@echo "$(YELLOW)⏹  Arrêt des services...$(NC)"
	@docker-compose down

restart: stop start ## Redémarrer tout

status: ## Vérifier l'état des services
	@echo "$(GREEN)📊 État des services:$(NC)"
	@docker-compose ps

logs: ## Afficher les logs de tous les services
	@docker-compose logs -f

logs-generator: ## Logs du générateur de données
	@docker-compose logs -f data-generator

logs-consumer: ## Logs du consumer Kafka
	@docker-compose logs -f kafka-consumer

logs-spark: ## Logs de Spark
	@docker-compose logs -f spark-master spark-worker

logs-airflow: ## Logs d'Airflow
	@docker-compose logs -f airflow-webserver airflow-scheduler

logs-kafka: ## Logs de Kafka
	@docker-compose logs -f kafka

test: ## Lancer les tests du pipeline
	@echo "$(GREEN)🧪 Lancement des tests...$(NC)"
	@./test_pipeline.sh

analyze: ## Analyser les résultats
	@echo "$(GREEN)📊 Analyse des résultats...$(NC)"
	@python3 analyze_results.py

collect-start: ## Démarrer la collecte de données
	@echo "$(GREEN)📡 Démarrage de la collecte...$(NC)"
	@docker-compose up -d data-generator kafka-consumer
	@echo "$(GREEN)✓ Collecte démarrée. Attendez 5 minutes avant de lancer Spark.$(NC)"

collect-stop: ## Arrêter la collecte
	@docker-compose stop data-generator kafka-consumer

spark-run: ## Lancer le traitement Spark
	@echo "$(GREEN)⚡ Lancement du traitement Spark...$(NC)"
	@docker cp spark-processing/processing.py spark-master:/app/
	@docker exec spark-master spark-submit \
		--master spark://spark-master:7077 \
		--deploy-mode client \
		--executor-memory 2g \
		--executor-cores 2 \
		/app/processing.py

airflow-trigger: ## Déclencher le DAG Airflow manuellement
	@echo "$(GREEN)🔄 Déclenchement du DAG Airflow...$(NC)"
	@docker exec airflow-webserver airflow dags trigger traffic_data_pipeline

kafka-topics: ## Lister les topics Kafka
	@docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

kafka-consume: ## Consommer des messages Kafka (test)
	@docker exec kafka kafka-console-consumer \
		--bootstrap-server localhost:9092 \
		--topic traffic-events \
		--from-beginning \
		--max-messages 10

hdfs-list: ## Lister les fichiers HDFS
	@docker exec namenode hdfs dfs -ls -R /data

hdfs-raw: ## Voir les données brutes HDFS
	@docker exec namenode hdfs dfs -ls -R /data/raw/traffic

hdfs-processed: ## Voir les données traitées HDFS
	@docker exec namenode hdfs dfs -ls -R /data/processed/traffic

hdfs-analytics: ## Voir les données analytiques HDFS
	@docker exec namenode hdfs dfs -ls -R /data/analytics/traffic

clean: ## Nettoyer complètement le projet (ATTENTION: supprime les données)
	@echo "$(RED)⚠️  ATTENTION: Cette commande va supprimer TOUTES les données$(NC)"
	@echo "$(RED)Appuyez sur Ctrl+C pour annuler, ou Entrée pour continuer$(NC)"
	@read confirm
	@docker-compose down -v
	@docker system prune -f
	@echo "$(GREEN)✓ Nettoyage terminé$(NC)"

rebuild: ## Reconstruire toutes les images Docker
	@echo "$(GREEN)🔨 Reconstruction des images...$(NC)"
	@docker-compose build --no-cache

ui-hdfs: ## Ouvrir l'interface HDFS
	@echo "$(GREEN)🌐 Ouverture de HDFS UI...$(NC)"
	@open http://localhost:9870 || xdg-open http://localhost:9870 || echo "Ouvrez http://localhost:9870"

ui-spark: ## Ouvrir l'interface Spark
	@echo "$(GREEN)🌐 Ouverture de Spark UI...$(NC)"
	@open http://localhost:8080 || xdg-open http://localhost:8080 || echo "Ouvrez http://localhost:8080"

ui-airflow: ## Ouvrir l'interface Airflow
	@echo "$(GREEN)🌐 Ouverture de Airflow UI...$(NC)"
	@open http://localhost:8081 || xdg-open http://localhost:8081 || echo "Ouvrez http://localhost:8081"

ui-grafana: ## Ouvrir Grafana
	@echo "$(GREEN)🌐 Ouverture de Grafana...$(NC)"
	@open http://localhost:3000 || xdg-open http://localhost:3000 || echo "Ouvrez http://localhost:3000"

ui-all: ## Ouvrir toutes les interfaces
	@make ui-hdfs
	@sleep 1
	@make ui-spark
	@sleep 1
	@make ui-airflow
	@sleep 1
	@make ui-grafana

demo: install start collect-start ## Démo complète automatique
	@echo "$(GREEN)🎬 Démo automatique lancée!$(NC)"
	@echo ""
	@echo "$(YELLOW)Étapes en cours:$(NC)"
	@echo "  1. ✓ Infrastructure démarrée"
	@echo "  2. ✓ Collecte de données lancée"
	@echo "  3. ⏳ Attendre 5 minutes..."
	@echo ""
	@echo "$(YELLOW)Prochaines étapes manuelles:$(NC)"
	@echo "  - Après 5 min: make spark-run"
	@echo "  - Puis: make analyze"
	@echo "  - Enfin: make ui-all"

quick: ## Démarrage rapide complet
	@echo "$(GREEN)🚀 Démarrage rapide...$(NC)"
	@make install
	@make start
	@sleep 60
	@make collect-start
	@echo ""
	@echo "$(GREEN)✅ Pipeline démarré!$(NC)"
	@echo ""
	@echo "$(YELLOW)Prochaines étapes:$(NC)"
	@echo "  1. Attendre 5 minutes"
	@echo "  2. make spark-run"
	@echo "  3. make analyze"
	@echo "  4. make ui-grafana"

stats: ## Afficher des statistiques système
	@echo "$(GREEN)📊 Statistiques Docker:$(NC)"
	@docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.NetIO}}"

info: ## Afficher les informations du projet
	@echo "$(GREEN)ℹ️  Informations du Projet$(NC)"
	@echo ""
	@echo "$(YELLOW)Services disponibles:$(NC)"
	@docker-compose ps --format "table {{.Name}}\t{{.Status}}\t{{.Ports}}" 2>/dev/null || echo "Aucun service démarré"
	@echo ""
	@echo "$(YELLOW)URLs des interfaces:$(NC)"
	@echo "  • HDFS:    http://localhost:9870"
	@echo "  • Spark:   http://localhost:8080"
	@echo "  • Airflow: http://localhost:8081 (admin/admin)"
	@echo "  • Grafana: http://localhost:3000 (admin/admin)"
	@echo ""
	@echo "$(YELLOW)Commandes utiles:$(NC)"
	@echo "  make help          - Afficher l'aide"
	@echo "  make quick         - Démarrage rapide"
	@echo "  make test          - Tester le pipeline"
	@echo "  make spark-run     - Lancer Spark"
	@echo "  make analyze       - Analyser les résultats"

# Commande par défaut
.DEFAULT_GOAL := help