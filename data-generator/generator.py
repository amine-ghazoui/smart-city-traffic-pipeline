import json
import random
import time
import os
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Charger la configuration
CONFIG_PATH = os.path.join(os.path.dirname(__file__), 'config.json')
with open(CONFIG_PATH, 'r') as f:
    CONFIG = json.load(f)

# Configuration depuis config.json
KAFKA_BOOTSTRAP_SERVERS = CONFIG['kafka']['bootstrap_servers']
TOPIC_NAME = CONFIG['kafka']['topic']
ZONES = CONFIG['generation']['zones']
ROAD_TYPES = CONFIG['generation']['road_types']
SENSORS = [f'SENSOR_{i:03d}' for i in range(1, CONFIG['generation']['sensors_count'] + 1)]
ROADS = [f'ROAD_{i:03d}' for i in range(1, CONFIG['generation']['roads_count'] + 1)]

def get_time_factor():
    """Retourne un facteur basé sur l'heure et le jour pour simuler les patterns réalistes"""
    now = datetime.now()
    hour = now.hour
    is_weekend = now.weekday() >= 5  # Samedi = 5, Dimanche = 6
    
    # Facteur de base
    factor = 1.0
    
    if CONFIG['simulation']['enable_rush_hours']:
        # Heures de pointe du matin
        if CONFIG['simulation']['rush_hour_morning_start'] <= hour <= CONFIG['simulation']['rush_hour_morning_end']:
            factor = CONFIG['simulation']['rush_hour_multiplier']
        # Heures de pointe du soir
        elif CONFIG['simulation']['rush_hour_evening_start'] <= hour <= CONFIG['simulation']['rush_hour_evening_end']:
            factor = CONFIG['simulation']['rush_hour_multiplier']
        # Heures creuses (nuit)
        elif hour >= CONFIG['simulation']['night_hours_start'] or hour <= CONFIG['simulation']['night_hours_end']:
            factor = CONFIG['simulation']['night_hours_multiplier']
    
    # Réduction pour le weekend
    if CONFIG['simulation']['enable_weekend_pattern'] and is_weekend:
        factor *= CONFIG['simulation']['weekend_multiplier']
    
    return factor

def generate_traffic_event(sensor_id, road_id):
    """Génère un événement de trafic réaliste avec événements spéciaux"""
    zone = random.choice(ZONES)
    road_type = random.choice(ROAD_TYPES)
    time_factor = get_time_factor()
    
    # Paramètres selon le type de route
    if road_type == 'autoroute':
        base_speed = random.uniform(80, 120)
        base_count = random.randint(50, 200)
        base_occupancy = random.uniform(20, 70)
    elif road_type == 'avenue':
        base_speed = random.uniform(40, 70)
        base_count = random.randint(30, 150)
        base_occupancy = random.uniform(15, 60)
    elif road_type == 'boulevard':
        base_speed = random.uniform(35, 60)
        base_count = random.randint(25, 120)
        base_occupancy = random.uniform(15, 55)
    else:  # rue
        base_speed = random.uniform(20, 50)
        base_count = random.randint(10, 80)
        base_occupancy = random.uniform(10, 50)
    
    # Application du facteur temporel
    vehicle_count = int(base_count * time_factor)
    occupancy_rate = min(100, base_occupancy * time_factor)
    
    # Événements spéciaux
    event_type = 'normal'
    if CONFIG['simulation']['enable_special_events']:
        # Accident - réduit drastiquement la vitesse
        if random.random() < CONFIG['simulation']['accident_probability']:
            event_type = 'accident'
            base_speed *= 0.2
            occupancy_rate = min(100, occupancy_rate * 1.5)
            vehicle_count = int(vehicle_count * 1.3)
        # Travaux - impact modéré
        elif random.random() < CONFIG['simulation']['roadwork_probability']:
            event_type = 'roadwork'
            base_speed *= 0.6
            occupancy_rate = min(100, occupancy_rate * 1.2)
    
    # La vitesse diminue avec la congestion
    speed_factor = 1 - (occupancy_rate / 150)
    average_speed = max(5, base_speed * speed_factor)
    
    event = {
        'sensor_id': sensor_id,
        'road_id': road_id,
        'road_type': road_type,
        'zone': zone,
        'vehicle_count': vehicle_count,
        'average_speed': round(average_speed, 2),
        'occupancy_rate': round(occupancy_rate, 2),
        'event_time': datetime.now().isoformat(),
        'event_type': event_type
    }
    
    return event

def create_kafka_producer():
    """Crée et retourne un producer Kafka avec configuration optimisée"""
    max_retries = 10
    retry_delay = 5
    
    for attempt in range(max_retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks=CONFIG['kafka']['acks'],
                retries=CONFIG['kafka']['retries'],
                compression_type=CONFIG['kafka']['compression_type'],
                max_in_flight_requests_per_connection=1,
                batch_size=CONFIG['kafka']['batch_size'] * 1024  # Convert to bytes
            )
            logger.info("✓ Connexion à Kafka réussie")
            logger.info(f"  - Partitionnement: par zone")
            logger.info(f"  - Compression: {CONFIG['kafka']['compression_type']}")
            return producer
        except KafkaError as e:
            logger.warning(f"Tentative {attempt + 1}/{max_retries} - Erreur: {e}")
            if attempt < max_retries - 1:
                time.sleep(retry_delay)
            else:
                raise
    
    return None

def main():
    """Fonction principale - génère et envoie des événements en continu"""
    logger.info("🚀 Démarrage du générateur de données de trafic")
    
    # Création du producer
    producer = create_kafka_producer()
    
    if not producer:
        logger.error("❌ Impossible de se connecter à Kafka")
        return
    
    events_sent = 0
    
    try:
        while True:
            # Génère plusieurs événements par cycle
            num_events = random.randint(
                CONFIG['generation']['events_per_cycle_min'],
                CONFIG['generation']['events_per_cycle_max']
            )
            
            for _ in range(num_events):
                sensor = random.choice(SENSORS)
                road = random.choice(ROADS)
                
                event = generate_traffic_event(sensor, road)
                
                # Envoi à Kafka avec partitionnement par zone
                # La clé détermine la partition pour garantir que tous les événements
                # d'une même zone vont dans la même partition
                future = producer.send(
                    TOPIC_NAME,
                    key=event['zone'],  # Partitionnement par zone
                    value=event
                )
                
                try:
                    record_metadata = future.get(timeout=10)
                    events_sent += 1
                    
                    if CONFIG['monitoring']['enable_metrics'] and \
                       events_sent % CONFIG['monitoring']['log_interval_events'] == 0:
                        logger.info(
                            f"✓ {events_sent} événements envoyés - "
                            f"Dernier: {event['zone']}, {event['road_type']}, "
                            f"Type: {event['event_type']}, "
                            f"Partition: {record_metadata.partition}"
                        )
                
                except KafkaError as e:
                    logger.error(f"❌ Erreur d'envoi: {e}")
            
            # Pause entre les cycles
            time.sleep(CONFIG['generation']['cycle_interval_seconds'])
    
    except KeyboardInterrupt:
        logger.info("\n⏹ Arrêt du générateur")
    
    finally:
        producer.flush()
        producer.close()
        logger.info(f"📊 Total d'événements envoyés: {events_sent}")

if __name__ == "__main__":
    main()