from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime, timedelta
import logging

logger = logging.getLogger(__name__)

# Configuration par défaut du DAG
default_args = {
    'owner': 'smart-city',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Définition du DAG
dag = DAG(
    'traffic_data_pipeline',
    default_args=default_args,
    description='Pipeline Big Data pour analyse du trafic urbain',
    schedule_interval='@hourly',  # Exécution toutes les heures
    catchup=False,
    tags=['traffic', 'smart-city', 'big-data'],
)

def check_data_availability(**kwargs):
    """Vérifie la disponibilité des données dans HDFS"""
    from hdfs import InsecureClient
    
    try:
        client = InsecureClient('http://namenode:9870', user='root')
        
        # Vérifier si le répertoire raw existe et contient des données
        files = client.list('/data/raw/traffic', status=True)
        
        if not files:
            raise ValueError("Aucune donnée disponible dans /data/raw/traffic")
        
        total_size = sum(f[1]['length'] for f in files if f[1]['type'] == 'FILE')
        logger.info(f"✓ Données disponibles: {len(files)} fichiers, {total_size} bytes")
        
        return True
    
    except Exception as e:
        logger.error(f"❌ Erreur vérification données: {e}")
        raise

def validate_processed_data(**kwargs):
    """Valide les données traitées"""
    from hdfs import InsecureClient
    
    try:
        client = InsecureClient('http://namenode:9870', user='root')
        
        # Vérifier les répertoires de sortie
        output_dirs = [
            '/data/processed/traffic/zone_statistics',
            '/data/processed/traffic/road_statistics',
            '/data/processed/traffic/congested_zones'
        ]
        
        for directory in output_dirs:
            try:
                files = client.list(directory)
                logger.info(f"✓ {directory}: {len(files)} fichiers")
            except Exception:
                raise ValueError(f"Répertoire manquant: {directory}")
        
        logger.info("✓ Validation réussie")
        return True
    
    except Exception as e:
        logger.error(f"❌ Erreur validation: {e}")
        raise

def generate_report(**kwargs):
    """Génère un rapport de synthèse"""
    from hdfs import InsecureClient
    from datetime import datetime
    
    try:
        client = InsecureClient('http://namenode:9870', user='root')
        
        report = f"""
        ==========================================
        RAPPORT PIPELINE TRAFIC URBAIN
        ==========================================
        Date: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
        
        Exécution: {kwargs['dag_run'].run_id}
        
        Statut: SUCCESS
        ==========================================
        """
        
        # Sauvegarder le rapport
        report_path = f"/data/reports/report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.txt"
        
        try:
            client.makedirs('/data/reports')
        except:
            pass
        
        with client.write(report_path, encoding='utf-8') as writer:
            writer.write(report)
        
        logger.info(report)
        logger.info(f"✓ Rapport sauvegardé: {report_path}")
        
        return True
    
    except Exception as e:
        logger.error(f"❌ Erreur génération rapport: {e}")
        raise

# Tâche 1: Vérification des données
check_data = PythonOperator(
    task_id='check_data_availability',
    python_callable=check_data_availability,
    dag=dag,
)

# Tâche 2: Traitement Spark
# Note: Dans un environnement réel, utilisez SparkSubmitOperator
# Pour simplifier, on utilise BashOperator qui lance le script
process_data = BashOperator(
    task_id='spark_processing',
    bash_command='docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --deploy-mode client \
        /tmp/app/processing.py',
    dag=dag,
)

# Tâche 3: Validation des données traitées
validate_data = PythonOperator(
    task_id='validate_processed_data',
    python_callable=validate_processed_data,
    dag=dag,
)

# Tâche 4: Génération du rapport
create_report = PythonOperator(
    task_id='generate_report',
    python_callable=generate_report,
    dag=dag,
)

# Tâche 5: Nettoyage (optionnel)
cleanup = BashOperator(
    task_id='cleanup_old_data',
    bash_command='echo "Nettoyage des anciennes données..."',
    dag=dag,
)

# Définition des dépendances
check_data >> process_data >> validate_data >> create_report >> cleanup
