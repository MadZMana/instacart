#!/usr/bin/env bash
# Tahap 1 (Ingest): buat zona HDFS dan upload 6 CSV mentah ke /instacart/raw
# Folder ./data di host ter-mount read-only di container namenode sebagai /dataset
set -e
cd "$(dirname "$0")/.."
docker exec namenode hdfs dfs -mkdir -p /instacart/raw /instacart/curated /instacart/features /instacart/output
for f in data/raw/*.csv; do
  name=$(basename "$f")
  echo "put $name"
  docker exec namenode hdfs dfs -put -f "/dataset/raw/$name" "/instacart/raw/$name"
done
docker exec namenode hdfs dfs -ls -h /instacart/raw
docker exec namenode hdfs dfs -du -s -h /instacart/raw
