#!/usr/bin/env bash
# Matikan semua container (data HDFS tetap tersimpan di ./hdfs)
cd "$(dirname "$0")/.."
docker compose down
