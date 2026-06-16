#!/usr/bin/env bash
# build.sh
# =========
# Build the shard-router Lambda Layer JAR and package it for upload.
#
# WHAT THIS DOES:
#   1. Runs `mvn package` in riskpulse/router/ to produce a fat JAR
#      (via maven-shade-plugin, all deps bundled, no separate classpath needed)
#   2. Wraps the JAR in the directory structure Lambda Layers require:
#      java/lib/<jar>  -- Java Lambda Layer convention
#   3. Creates shard-router-layer.zip (upload this to Lambda Layers via console or CLI)
#   4. Prints the CLI command to publish the layer and retrieve its ARN for CDK
#
# PREREQUISITES:
#   - Java 11+  (check: java -version)
#   - Maven 3.8+ (check: mvn -version)
#   - AWS CLI configured (check: aws sts get-caller-identity)
#
# USAGE:
#   cd riskpulse
#   bash scripts/build.sh
#
#   # After upload, set the layer ARN in CDK deploy:
#   bash scripts/deploy.sh --layer-arn <arn>

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
ROUTER_DIR="$ROOT_DIR/router"
BUILD_DIR="$ROOT_DIR/build"
LAYER_ZIP="$BUILD_DIR/shard-router-layer.zip"
LAYER_NAME="riskpulse-shard-router"

echo "========================================="
echo "  RiskPulse Shard Router Layer Build"
echo "========================================="
echo ""

# --- 1. Build fat JAR ---
echo "[1/3] Building fat JAR with Maven..."
cd "$ROUTER_DIR"
mvn package -q -DskipTests

JAR_FILE="$ROUTER_DIR/target/shard-router-1.0.0.jar"
if [[ ! -f "$JAR_FILE" ]]; then
    echo "ERROR: Expected JAR not found at $JAR_FILE"
    exit 1
fi
JAR_SIZE=$(du -sh "$JAR_FILE" | cut -f1)
echo "  -> Built: $JAR_FILE ($JAR_SIZE)"

# --- 2. Package into Lambda Layer zip ---
echo "[2/3] Packaging Lambda Layer zip..."
rm -rf "$BUILD_DIR/layer-staging"
mkdir -p "$BUILD_DIR/layer-staging/java/lib"
cp "$JAR_FILE" "$BUILD_DIR/layer-staging/java/lib/"

mkdir -p "$BUILD_DIR"
cd "$BUILD_DIR/layer-staging"
zip -qr "$LAYER_ZIP" java/
LAYER_SIZE=$(du -sh "$LAYER_ZIP" | cut -f1)
echo "  -> Layer zip: $LAYER_ZIP ($LAYER_SIZE)"

# Lambda Layer size limit check (50MB zipped, 250MB unzipped)
LAYER_BYTES=$(stat -f%z "$LAYER_ZIP" 2>/dev/null || stat -c%s "$LAYER_ZIP")
if [[ "$LAYER_BYTES" -gt $((50 * 1024 * 1024)) ]]; then
    echo "WARNING: Layer zip is >50MB ($LAYER_SIZE). AWS Lambda limit is 50MB zipped."
fi

# --- 3. Print upload instructions ---
echo "[3/3] Layer zip ready."
echo ""
echo "Next steps:"
echo ""
echo "  # Publish the layer to AWS Lambda:"
echo "  aws lambda publish-layer-version \\"
echo "    --layer-name $LAYER_NAME \\"
echo "    --zip-file fileb://$LAYER_ZIP \\"
echo "    --compatible-runtimes java11 java17 \\"
echo "    --description 'RiskPulse consistent-hash shard router' \\"
echo "    --query 'LayerVersionArn' --output text"
echo ""
echo "  # Then deploy CDK with the layer ARN:"
echo "  bash scripts/deploy.sh --layer-arn <arn-from-above>"
echo ""
echo "Build complete."
