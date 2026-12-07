#!/usr/bin/env bash
cd "$(dirname "$0")/.."
IP=$(ip -4 addr show tailscale0 2>/dev/null | grep -oP '(?<=inet )[\d.]+' || true)
IP=${IP:-$(hostname -I | awk '{print $1}')}
TOKEN=$(grep -oP '(?<=JUPYTER_TOKEN=).*' .env 2>/dev/null || echo bigdata)
docker compose ps --format "table {{.Name}}\t{{.Status}}"
echo
docker exec namenode hdfs dfsadmin -report 2>/dev/null | grep -E "Live datanodes|DFS Used:|DFS Remaining:" | head -3
echo
echo "JupyterLab   : http://$IP:8888/lab?token=$TOKEN"
echo "HDFS UI      : http://$IP:9870"
echo "Spark Master : http://$IP:8080"
echo "Spark Worker : http://$IP:8081"
echo "Spark App UI : http://$IP:4040   (aktif saat SparkSession di notebook hidup)"
