#!/usr/bin/env python3
"""
Script d'analyse des résultats du pipeline de trafic urbain
Lit les données depuis HDFS et génère des rapports
"""

import json
import sys
from hdfs import InsecureClient
from datetime import datetime
from collections import defaultdict

HDFS_URL = 'http://localhost:9870'
HDFS_USER = 'root'

def connect_hdfs():
    """Connexion à HDFS"""
    try:
        client = InsecureClient(HDFS_URL, user=HDFS_USER)
        return client
    except Exception as e:
        print(f"❌ Erreur connexion HDFS: {e}")
        return None

def analyze_raw_data(client):
    """Analyse les données brutes"""
    print("\n📊 ANALYSE DES DONNÉES BRUTES")
    print("=" * 60)
    
    try:
        # Lister les répertoires de dates
        dates = client.list('/data/raw/traffic')
        print(f"📅 Dates disponibles: {len(dates)}")
        
        total_events = 0
        zones_data = defaultdict(int)
        
        for date_dir in dates:
            if date_dir.startswith('date='):
                date_path = f'/data/raw/traffic/{date_dir}'
                zones = client.list(date_path)
                
                for zone_dir in zones:
                    if zone_dir.startswith('zone='):
                        zone_name = zone_dir.replace('zone=', '').replace('_', ' ')
                        zone_path = f'{date_path}/{zone_dir}'
                        
                        files = client.list(zone_path)
                        file_count = len([f for f in files if f.endswith('.json')])
                        
                        zones_data[zone_name] += file_count
                        total_events += file_count
        
        print(f"📈 Total fichiers d'événements: {total_events}")
        print(f"\n🗺️  Répartition par zone:")
        for zone, count in sorted(zones_data.items(), key=lambda x: x[1], reverse=True):
            print(f"  • {zone}: {count} fichiers")
        
        return True
    
    except Exception as e:
        print(f"❌ Erreur analyse: {e}")
        return False

def analyze_processed_data(client):
    """Analyse les données traitées"""
    print("\n\n📈 ANALYSE DES DONNÉES TRAITÉES")
    print("=" * 60)
    
    try:
        # Vérifier les répertoires de sortie
        outputs = [
            '/data/processed/traffic/zone_statistics',
            '/data/processed/traffic/road_statistics',
            '/data/processed/traffic/congested_zones',
            '/data/processed/traffic/hourly_patterns'
        ]
        
        for output_path in outputs:
            try:
                files = client.list(output_path)
                parquet_files = [f for f in files if f.endswith('.parquet') or f == '_SUCCESS']
                status = "✅" if parquet_files else "⚠️"
                print(f"{status} {output_path.split('/')[-1]}: {len(parquet_files)} fichiers")
            except Exception:
                print(f"❌ {output_path.split('/')[-1]}: Non trouvé")
        
        return True
    
    except Exception as e:
        print(f"❌ Erreur analyse: {e}")
        return False

def analyze_analytics_zone(client):
    """Analyse la zone analytics"""
    print("\n\n💾 ANALYSE DE LA ZONE ANALYTICS")
    print("=" * 60)
    
    try:
        analytics_paths = [
            '/data/analytics/traffic/events',
            '/data/analytics/traffic/zone_aggregates',
            '/data/analytics/traffic/road_aggregates'
        ]
        
        for path in analytics_paths:
            try:
                # Vérifier si le répertoire existe
                status = client.status(path, strict=False)
                if status:
                    files = client.list(path)
                    
                    # Compter les partitions si c'est le répertoire events
                    if 'events' in path:
                        partitions = [f for f in files if f.startswith('zone=')]
                        print(f"✅ {path.split('/')[-1]}: {len(partitions)} partitions par zone")
                    else:
                        parquet_count = len([f for f in files if f.endswith('.parquet')])
                        print(f"✅ {path.split('/')[-1]}: {parquet_count} fichiers Parquet")
                else:
                    print(f"⚠️  {path.split('/')[-1]}: Non trouvé")
            except Exception as e:
                print(f"❌ {path.split('/')[-1]}: Erreur - {e}")
        
        return True
    
    except Exception as e:
        print(f"❌ Erreur analyse: {e}")
        return False

def generate_summary(client):
    """Génère un résumé global"""
    print("\n\n📋 RÉSUMÉ GLOBAL")
    print("=" * 60)
    
    try:
        # Calculer la taille totale des données
        total_size = 0
        
        for base_path in ['/data/raw', '/data/processed', '/data/analytics']:
            try:
                status = client.content(base_path, strict=False)
                if status:
                    for item in status:
                        if item['type'] == 'FILE':
                            total_size += item['length']
            except Exception:
                pass
        
        # Convertir en MB
        total_size_mb = total_size / (1024 * 1024)
        
        print(f"💾 Taille totale des données: {total_size_mb:.2f} MB")
        print(f"📅 Date d'analyse: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        
        # Vérifier les rapports Airflow
        try:
            reports = client.list('/data/reports')
            print(f"📄 Rapports Airflow générés: {len(reports)}")
        except Exception:
            print(f"📄 Rapports Airflow: Aucun")
        
        return True
    
    except Exception as e:
        print(f"❌ Erreur génération résumé: {e}")
        return False

def main():
    """Fonction principale"""
    print("\n" + "=" * 60)
    print("🏙️  ANALYSE DU PIPELINE SMART CITY TRAFFIC")
    print("=" * 60)
    
    # Connexion HDFS
    client = connect_hdfs()
    if not client:
        sys.exit(1)
    
    # Analyses
    analyze_raw_data(client)
    analyze_processed_data(client)
    analyze_analytics_zone(client)
    generate_summary(client)
    
    print("\n" + "=" * 60)
    print("✅ Analyse terminée!")
    print("=" * 60 + "\n")

if __name__ == "__main__":
    main()
