#!/usr/bin/env bash
# Builds dist/stream_processor_lambda.zip for the Kinesis-triggered Lambda
# (handler: stream_processor.lambda_handler.handler, runtime python3.12, x86_64).
# boto3 is provided by the Lambda runtime; only `requests` (+ deps) is vendored.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DIST="$ROOT/dist"
BUILD="$DIST/lambda_build"
ZIP="$DIST/stream_processor_lambda.zip"
PYTHON="${PYTHON:-python3}"

rm -rf "$BUILD" "$ZIP"
mkdir -p "$BUILD"

# Pin `requests` to the version used by the stream processor image.
REQUESTS_SPEC="$(grep -E '^requests' "$ROOT/stream_processor/requirements.txt" | head -n1 || true)"
REQUESTS_SPEC="${REQUESTS_SPEC:-requests}"

"$PYTHON" -m pip install \
  --quiet \
  --target "$BUILD" \
  --platform manylinux2014_x86_64 \
  --implementation cp \
  --python-version 3.12 \
  --only-binary=:all: \
  "$REQUESTS_SPEC"

cp -R "$ROOT/playsynapse" "$ROOT/stream_processor" "$BUILD/"
find "$BUILD" -name '__pycache__' -type d -prune -exec rm -rf {} +
rm -f "$BUILD/stream_processor/Dockerfile" "$BUILD/stream_processor/requirements.txt"

(cd "$BUILD" && zip -q -r -X "$ZIP" .)
rm -rf "$BUILD"

echo "Built $ZIP ($(du -h "$ZIP" | cut -f1))"
