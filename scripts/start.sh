#!/usr/bin/env bash
# Nyalakan seluruh cluster (build image Spark kalau belum ada)
set -e
cd "$(dirname "$0")/.."
mkdir -p hdfs/namenode hdfs/datanode output
docker compose build spark-master
docker compose up -d
echo "Menunggu HDFS keluar dari safemode..."
until docker exec namenode hdfs dfsadmin -safemode get 2>/dev/null | grep -q "OFF"; do sleep 2; done
./scripts/status.sh
