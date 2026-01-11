import json
import logging
from datetime import datetime
from kafka import KafkaConsumer
from hdfs import InsecureClient
import time

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuration
KAFKA_BOOTSTRAP_SERVERS = ['kafka:29092']
TOPIC_NAME = 'traffic-events'
HDFS_URL = 'http://namenode:9870'
HDFS_USER = 'root'

class TrafficDataConsumer:
    def __init__(self):
        self.consumer = None
        self.hdfs_client = None
        self.batch_size = 500  # Augmenté pour meilleure performance
        self.batch = []
        
    def connect_kafka(self):
        """Connexion au consumer Kafka"""
        max_retries = 10
        retry_delay = 5
        
        for attempt in range(max_retries):
            try:
                self.consumer = KafkaConsumer(
                    TOPIC_NAME,
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                    auto_offset_reset='earliest',
                    enable_auto_commit=True,
                    group_id='traffic-consumer-group',
                    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
                )
                logger.info("✓ Connexion à Kafka réussie")
                return True
            except Exception as e:
                logger.warning(f"Tentative {attempt + 1}/{max_retries} - Erreur: {e}")
                if attempt < max_retries - 1:
                    time.sleep(retry_delay)
        
        return False
    
    def connect_hdfs(self):
        """Connexion à HDFS"""
        max_retries = 10
        retry_delay = 5
        
        for attempt in range(max_retries):
            try:
                self.hdfs_client = InsecureClient(HDFS_URL, user=HDFS_USER)
                
                # Créer les répertoires nécessaires
                directories = [
                    '/data',
                    '/data/raw',
                    '/data/raw/traffic',
                    '/data/processed',
                    '/data/processed/traffic',
                    '/data/analytics',
                    '/data/analytics/traffic'
                ]
                
                for directory in directories:
                    try:
                        self.hdfs_client.makedirs(directory)
                        logger.info(f"✓ Répertoire créé: {directory}")
                    except Exception:
                        logger.info(f"✓ Répertoire existe déjà: {directory}")
                
                logger.info("✓ Connexion à HDFS réussie")
                return True
            
            except Exception as e:
                logger.warning(f"Tentative {attempt + 1}/{max_retries} - Erreur HDFS: {e}")
                if attempt < max_retries - 1:
                    time.sleep(retry_delay)
        
        return False
    
    def write_to_hdfs(self, data, zone, date_str):
        """Écrit les données dans HDFS avec organisation par date et zone"""
        max_retries = 3
        for attempt in range(max_retries):
            try:
                # Créer le chemin avec partitionnement par date et zone
                path = f"/data/raw/traffic/date={date_str}/zone={zone}"
                
                # Créer le répertoire s'il n'existe pas
                try:
                    self.hdfs_client.makedirs(path)
                except Exception:
                    pass  # Le répertoire existe déjà
                
                # Nom du fichier avec timestamp
                timestamp = datetime.now().strftime("%H%M%S")
                filename = f"{path}/traffic_{timestamp}.json"
                
                # Écrire les données
                with self.hdfs_client.write(filename, encoding='utf-8', overwrite=True) as writer:
                    json.dump(data, writer, indent=2)
                
                logger.info(f"✓ Données écrites: {filename} ({len(data)} événements)")
                return True
            
            except Exception as e:
                logger.error(f"❌ Erreur écriture HDFS (tentative {attempt + 1}/{max_retries}): {e}")
                if attempt < max_retries - 1:
                    time.sleep(2)
                else:
                    return False
        
        return False
    
    def process_batch(self):
        """Traite et écrit un batch de données"""
        if not self.batch:
            return
        
        # Grouper par date et zone
        groups = {}
        for event in self.batch:
            date_str = event['event_time'][:10]  # YYYY-MM-DD
            zone = event['zone'].replace(' ', '_')
            key = (date_str, zone)
            
            if key not in groups:
                groups[key] = []
            groups[key].append(event)
        
        # Écrire chaque groupe
        for (date_str, zone), events in groups.items():
            self.write_to_hdfs(events, zone, date_str)
        
        # Vider le batch
        self.batch = []
    
    def consume(self):
        """Consomme les messages et les écrit dans HDFS"""
        logger.info("🚀 Démarrage de la consommation...")
        
        events_consumed = 0
        
        try:
            for message in self.consumer:
                event = message.value
                self.batch.append(event)
                events_consumed += 1
                
                # Traiter le batch quand il atteint la taille configurée
                if len(self.batch) >= self.batch_size:
                    self.process_batch()
                    logger.info(f"📊 Total événements consommés: {events_consumed}")
        
        except KeyboardInterrupt:
            logger.info("\n⏹ Arrêt de la consommation")
        
        finally:
            # Traiter les événements restants
            if self.batch:
                self.process_batch()
            
            if self.consumer:
                self.consumer.close()
            
            logger.info(f"📊 Total final d'événements consommés: {events_consumed}")

def main():
    """Fonction principale"""
    consumer = TrafficDataConsumer()
    
    # Connexions
    if not consumer.connect_kafka():
        logger.error("❌ Impossible de se connecter à Kafka")
        return
    
    if not consumer.connect_hdfs():
        logger.error("❌ Impossible de se connecter à HDFS")
        return
    
    # Démarrer la consommation
    consumer.consume()

if __name__ == "__main__":
    main()