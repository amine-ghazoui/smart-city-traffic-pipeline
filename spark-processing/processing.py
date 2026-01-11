from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, sum as spark_sum, count, when, lit
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Seuils pour la détection de congestion
CONGESTION_THRESHOLDS = {
    'occupancy_high': 70,      # Taux d'occupation élevé
    'speed_low': 30,           # Vitesse basse (km/h)
    'vehicle_count_high': 100  # Nombre de véhicules élevé
}

def create_spark_session():
    """Crée une session Spark"""
    try:
        spark = SparkSession.builder \
            .appName("TrafficAnalysis") \
            .master("spark://spark-master:7077") \
            .config("spark.executor.memory", "2g") \
            .config("spark.executor.cores", "2") \
            .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
            .getOrCreate()
        
        spark.sparkContext.setLogLevel("WARN")
        logger.info("✓ Session Spark créée")
        return spark
    
    except Exception as e:
        logger.error(f"❌ Erreur création Spark: {e}")
        return None

def read_traffic_data(spark, path="/data/raw/traffic"):
    """Lit les données de trafic depuis HDFS avec optimisations"""
    try:
        # Schéma des données
        schema = StructType([
            StructField("sensor_id", StringType(), True),
            StructField("road_id", StringType(), True),
            StructField("road_type", StringType(), True),
            StructField("zone", StringType(), True),
            StructField("vehicle_count", IntegerType(), True),
            StructField("average_speed", DoubleType(), True),
            StructField("occupancy_rate", DoubleType(), True),
            StructField("event_time", StringType(), True),
            StructField("event_type", StringType(), True)
        ])
        
        # Lire tous les fichiers JSON
        df = spark.read \
            .schema(schema) \
            .option("mode", "PERMISSIVE") \
            .json(f"hdfs://namenode:9000{path}/*/*/*.json")
        
        # Repartitionner pour optimiser le traitement
        df = df.repartition(6, "zone")
        
        # Cache pour éviter de relire les données
        df.cache()
        
        count = df.count()
        logger.info(f"✓ Données lues: {count} événements")
        logger.info(f"✓ Données repartitionnées par zone (6 partitions)")
        logger.info(f"✓ Données mises en cache")
        
        return df
    
    except Exception as e:
        logger.error(f"❌ Erreur lecture données: {e}")
        return None

def calculate_zone_statistics(df):
    """Calcule les statistiques par zone"""
    zone_stats = df.groupBy("zone") \
        .agg(
            avg("vehicle_count").alias("avg_vehicle_count"),
            spark_sum("vehicle_count").alias("total_vehicles"),
            avg("average_speed").alias("avg_speed"),
            avg("occupancy_rate").alias("avg_occupancy"),
            count("*").alias("event_count")
        ) \
        .withColumn("congestion_level", 
            when(col("avg_occupancy") >= CONGESTION_THRESHOLDS['occupancy_high'], "Élevé")
            .when(col("avg_occupancy") >= 50, "Modéré")
            .otherwise("Faible")
        )
    
    logger.info("✓ Statistiques par zone calculées")
    return zone_stats

def calculate_road_statistics(df):
    """Calcule les statistiques par route"""
    road_stats = df.groupBy("road_id", "road_type") \
        .agg(
            avg("average_speed").alias("avg_speed"),
            avg("vehicle_count").alias("avg_vehicle_count"),
            avg("occupancy_rate").alias("avg_occupancy"),
            count("*").alias("measurements")
        ) \
        .orderBy(col("avg_occupancy").desc())
    
    logger.info("✓ Statistiques par route calculées")
    return road_stats

def identify_congested_areas(df):
    """Identifie les zones congestionnées"""
    congested = df.filter(
        (col("occupancy_rate") >= CONGESTION_THRESHOLDS['occupancy_high']) |
        (col("average_speed") <= CONGESTION_THRESHOLDS['speed_low']) |
        (col("vehicle_count") >= CONGESTION_THRESHOLDS['vehicle_count_high'])
    )
    
    congested_zones = congested.groupBy("zone", "road_type") \
        .agg(
            count("*").alias("congestion_events"),
            avg("occupancy_rate").alias("avg_occupancy"),
            avg("average_speed").alias("avg_speed"),
            avg("vehicle_count").alias("avg_vehicles")
        ) \
        .orderBy(col("congestion_events").desc())
    
    logger.info("✓ Zones congestionnées identifiées")
    return congested_zones

def calculate_hourly_patterns(df):
    """Analyse les patterns horaires"""
    from pyspark.sql.functions import hour, to_timestamp
    
    df_with_hour = df.withColumn("hour", hour(to_timestamp("event_time")))
    
    hourly_stats = df_with_hour.groupBy("hour", "road_type") \
        .agg(
            avg("vehicle_count").alias("avg_vehicles"),
            avg("average_speed").alias("avg_speed"),
            avg("occupancy_rate").alias("avg_occupancy")
        ) \
        .orderBy("hour", "road_type")
    
    logger.info("✓ Patterns horaires calculés")
    return hourly_stats

def save_results(df, path, format_type="parquet", partition_by=None):
    """Sauvegarde les résultats dans HDFS avec optimisations"""
    try:
        full_path = f"hdfs://namenode:9000{path}"
        
        writer = df.write.mode("overwrite")
        
        # Partitionnement si spécifié
        if partition_by:
            writer = writer.partitionBy(partition_by)
        
        if format_type == "parquet":
            writer.parquet(full_path)
        else:
            writer.json(full_path)
        
        logger.info(f"✓ Résultats sauvegardés: {path}")
        if partition_by:
            logger.info(f"  - Partitionné par: {partition_by}")
        return True
    
    except Exception as e:
        logger.error(f"❌ Erreur sauvegarde: {e}")
        return False

def validate_data_quality(df):
    """Valide la qualité des données et retourne un rapport"""
    logger.info("🔍 Validation de la qualité des données...")
    
    total_count = df.count()
    
    # Vérifier les valeurs nulles
    null_counts = {}
    for column in df.columns:
        null_count = df.filter(col(column).isNull()).count()
        if null_count > 0:
            null_counts[column] = null_count
    
    # Vérifier les valeurs aberrantes
    invalid_speed = df.filter((col("average_speed") < 0) | (col("average_speed") > 200)).count()
    invalid_occupancy = df.filter((col("occupancy_rate") < 0) | (col("occupancy_rate") > 100)).count()
    invalid_vehicles = df.filter(col("vehicle_count") < 0).count()
    
    # Calculer le taux de qualité
    invalid_total = invalid_speed + invalid_occupancy + invalid_vehicles
    quality_rate = ((total_count - invalid_total) / total_count * 100) if total_count > 0 else 0
    
    logger.info(f"📊 Rapport de qualité:")
    logger.info(f"  - Total événements: {total_count}")
    logger.info(f"  - Taux de qualité: {quality_rate:.2f}%")
    
    if null_counts:
        logger.warning(f"  ⚠️ Valeurs nulles détectées: {null_counts}")
    
    if invalid_speed > 0:
        logger.warning(f"  ⚠️ Vitesses invalides: {invalid_speed}")
    if invalid_occupancy > 0:
        logger.warning(f"  ⚠️ Taux d'occupation invalides: {invalid_occupancy}")
    if invalid_vehicles > 0:
        logger.warning(f"  ⚠️ Nombre de véhicules invalide: {invalid_vehicles}")
    
    # Nettoyer les données invalides
    clean_df = df.filter(
        (col("average_speed") >= 0) & (col("average_speed") <= 200) &
        (col("occupancy_rate") >= 0) & (col("occupancy_rate") <= 100) &
        (col("vehicle_count") >= 0)
    )
    
    logger.info(f"✓ Données nettoyées: {clean_df.count()} événements valides")
    
    return clean_df, quality_rate

def main():
    """Fonction principale du traitement"""
    logger.info("🚀 Démarrage du traitement Spark")
    
    # Créer la session Spark
    spark = create_spark_session()
    if not spark:
        return
    
    try:
        # Lire les données
        df = read_traffic_data(spark)
        if df is None or df.count() == 0:
            logger.warning("⚠ Aucune donnée à traiter")
            return
        
        # Validation de la qualité des données
        df_clean, quality_rate = validate_data_quality(df)
        
        # Afficher un aperçu
        logger.info("📊 Aperçu des données:")
        df_clean.show(5)
        
        # 1. Statistiques par zone
        logger.info("📈 Calcul des statistiques par zone...")
        zone_stats = calculate_zone_statistics(df_clean)
        save_results(zone_stats, "/data/processed/traffic/zone_statistics")
        zone_stats.show(10)
        
        # 2. Statistiques par route
        logger.info("📈 Calcul des statistiques par route...")
        road_stats = calculate_road_statistics(df_clean)
        save_results(road_stats, "/data/processed/traffic/road_statistics")
        road_stats.show(10)
        
        # 3. Zones congestionnées
        logger.info("🚨 Identification des zones congestionnées...")
        congested = identify_congested_areas(df_clean)
        save_results(congested, "/data/processed/traffic/congested_zones")
        logger.info("🚨 Zones les plus congestionnées:")
        congested.show(10)
        
        # 4. Patterns horaires
        logger.info("⏰ Analyse des patterns horaires...")
        hourly = calculate_hourly_patterns(df_clean)
        save_results(hourly, "/data/processed/traffic/hourly_patterns")
        
        # 5. Zone analytique - format Parquet optimisé
        logger.info("💾 Création de la zone analytique...")
        
        # Enrichir les données avec des métriques calculées
        analytics_df = df_clean.withColumn(
            "is_congested",
            when(
                (col("occupancy_rate") >= CONGESTION_THRESHOLDS['occupancy_high']) |
                (col("average_speed") <= CONGESTION_THRESHOLDS['speed_low']),
                lit(True)
            ).otherwise(lit(False))
        ).withColumn(
            "traffic_density",
            col("vehicle_count") / (col("average_speed") + 1)  # +1 pour éviter division par 0
        )
        
        # Sauvegarder en Parquet dans la zone analytics avec partitionnement
        save_results(analytics_df, "/data/analytics/traffic/events", format_type="parquet", partition_by="zone")
        save_results(zone_stats, "/data/analytics/traffic/zone_aggregates", format_type="parquet")
        save_results(road_stats, "/data/analytics/traffic/road_aggregates", format_type="parquet")
        
        logger.info("✅ Traitement terminé avec succès")
        
        # Statistiques finales
        logger.info(f"""
        📊 RÉSUMÉ DU TRAITEMENT:
        - Événements traités: {df.count()}
        - Événements valides: {df_clean.count()}
        - Taux de qualité: {quality_rate:.2f}%
        - Zones analysées: {zone_stats.count()}
        - Routes analysées: {road_stats.count()}
        - Zones congestionnées: {congested.count()}
        """)
    
    except Exception as e:
        logger.error(f"❌ Erreur traitement: {e}")
    
    finally:
        spark.stop()
        logger.info("⏹ Session Spark terminée")

if __name__ == "__main__":
    main()