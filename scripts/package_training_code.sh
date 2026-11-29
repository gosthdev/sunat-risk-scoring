#!/usr/bin/env bash
# Empaqueta el código de entrenamiento como sourcedir.tar.gz para SageMaker (script mode)
# y lo sube a s3://<gold-bucket>/code/sourcedir.tar.gz.
#
# Uso: bash scripts/package_training_code.sh <gold-bucket>
set -euo pipefail

GOLD_BUCKET="${1:?Uso: $0 <gold-bucket>}"
STAGE="$(mktemp -d)"
trap 'rm -rf "${STAGE}"' EXIT

cp src/models/train.py src/models/explainability.py src/models/export_outputs.py src/models/target_encoding.py \
   src/models/orchestrator.py src/models/launch_manual.py "${STAGE}/"
cp -r src/models/evaluation "${STAGE}/evaluation"
find "${STAGE}/evaluation" -name __pycache__ -prune -exec rm -rf {} +
cp config/experiments.yml "${STAGE}/experiments.yml"
# pyspark corre en modo local dentro del contenedor sklearn; Java 17 llega por pip (jdk4py).
# setuptools: pyspark.ml 3.5 importa distutils, que Python 3.12 ya no trae.
cat > "${STAGE}/requirements.txt" <<'REQ'
pyspark==3.5.8
jdk4py==17.0.9.2
setuptools
pyarrow>=14.0.0
pyyaml>=6.0
s3fs>=2023.12.0
smart-open>=6.4.0
REQ

tar -czf "${STAGE}/sourcedir.tar.gz" -C "${STAGE}" train.py explainability.py export_outputs.py target_encoding.py orchestrator.py launch_manual.py evaluation experiments.yml requirements.txt
aws s3 cp "${STAGE}/sourcedir.tar.gz" "s3://${GOLD_BUCKET}/code/sourcedir.tar.gz"
echo "Código de entrenamiento subido a s3://${GOLD_BUCKET}/code/sourcedir.tar.gz"
