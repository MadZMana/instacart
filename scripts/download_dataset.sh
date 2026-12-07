#!/usr/bin/env bash
# Unduh dataset Instacart (Kaggle: psparks/instacart-market-basket-analysis) ke data/raw
set -e
cd "$(dirname "$0")/../data"
URL=https://www.kaggle.com/api/v1/datasets/download/psparks/instacart-market-basket-analysis
[ -f instacart.zip ] || curl -L --fail -o instacart.zip "$URL"
mkdir -p raw && unzip -o -j instacart.zip '*.csv' -d raw
ls -lh raw
