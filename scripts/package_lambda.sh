#!/usr/bin/env bash
# Assemble the Lambda bundle in build/lambda/: the handler plus the s3l package.
# boto3 is already in the Lambda Python runtime, so nothing else is needed.
set -euo pipefail
cd "$(dirname "$0")/.."
rm -rf build/lambda
mkdir -p build/lambda
cp lambda/handler.py build/lambda/
cp -R s3l build/lambda/s3l
find build/lambda -name '__pycache__' -prune -exec rm -rf {} +
echo "Lambda bundle ready in build/lambda/"
