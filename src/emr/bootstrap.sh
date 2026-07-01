#!/bin/bash
# bootstrap.sh — Install Python packages on EMR cluster nodes
set -euo pipefail

echo "=== Healthcare Lakehouse EMR Bootstrap ==="
sudo pip3 install --upgrade pip
sudo pip3 install boto3 pyarrow pandas numpy scikit-learn

echo "=== Bootstrap complete ==="
