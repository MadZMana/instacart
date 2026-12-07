#!/usr/bin/env bash
# Shortcut: ./scripts/hdfs.sh dfs -ls /instacart   ==  hdfs dfs -ls /instacart (di container namenode)
docker exec -it namenode hdfs "$@"
