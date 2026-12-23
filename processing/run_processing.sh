#!/usr/bin/env bash
set -euo pipefail

/opt/spark/bin/spark-submit --master local[*] --driver-memory 2g /app/preprocess.py
/opt/spark/bin/spark-submit --master local[*] --driver-memory 2g /app/aggregate.py
