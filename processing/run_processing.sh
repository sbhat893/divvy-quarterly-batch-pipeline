#!/usr/bin/env bash
set -euo pipefail

# Step 1: Run monthly cleaning, feature engineering, and privacy masking
/opt/spark/bin/spark-submit --master local[*] --driver-memory 2g /app/preprocess.py
# Step 2: Aggregate curated monthly partitions into quarterly ML features
/opt/spark/bin/spark-submit --master local[*] --driver-memory 2g /app/aggregate.py
