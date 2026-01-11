#!/bin/bash

# Script de sauvegarde des données HDFS

BACKUP_DIR="./backups"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
BACKUP_PATH="$BACKUP_DIR/hdfs_backup_$TIMESTAMP"

echo "💾 Sauvegarde des données HDFS..."
echo ""

# Créer le répertoire de sauvegarde
mkdir -p "$BACKUP_PATH"

# Fonction de sauvegarde
backup_hdfs_path() {
    local hdfs_path=$1
    local local_path="$BACKUP_PATH$(dirname $hdfs_path)"
    
    echo "📦 Sauvegarde de $hdfs_path..."
    
    # Créer le répertoire local
    mkdir -p "$local_path"
    
    # Copier depuis HDFS
    docker exec namenode hdfs dfs -get "$hdfs_path" "/tmp/backup" 2>/dev/null
    docker cp namenode:/tmp/backup "$local_path/" 2>/dev/null
    
    if [ $? -eq 0 ]; then
        echo "  ✅ OK"
    else
        echo "  ⚠️  Pas de données"
    fi
}

# Sauvegarder les différentes zones
backup_hdfs_path "/data/raw/traffic"
backup_hdfs_path "/data/processed/traffic"
backup_hdfs_path "/data/analytics/traffic"
backup_hdfs_path "/data/reports"

# Créer une archive
echo ""
echo "🗜️  Compression de la sauvegarde..."
cd "$BACKUP_DIR"
tar -czf "hdfs_backup_$TIMESTAMP.tar.gz" "hdfs_backup_$TIMESTAMP" 2>/dev/null

if [ $? -eq 0 ]; then
    # Supprimer le répertoire non compressé
    rm -rf "hdfs_backup_$TIMESTAMP"
    
    BACKUP_SIZE=$(du -h "hdfs_backup_$TIMESTAMP.tar.gz" | cut -f1)
    echo "✅ Sauvegarde créée: hdfs_backup_$TIMESTAMP.tar.gz ($BACKUP_SIZE)"
    
    # Nettoyer les anciennes sauvegardes (garder les 5 dernières)
    echo ""
    echo "🧹 Nettoyage des anciennes sauvegardes..."
    ls -t hdfs_backup_*.tar.gz | tail -n +6 | xargs -r rm
    
    echo ""
    echo "📋 Sauvegardes disponibles:"
    ls -lh hdfs_backup_*.tar.gz 2>/dev/null || echo "  Aucune sauvegarde"
else
    echo "❌ Erreur lors de la compression"
    exit 1
fi

echo ""
echo "✅ Sauvegarde terminée!"
