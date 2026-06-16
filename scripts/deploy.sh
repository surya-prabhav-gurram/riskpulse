#!/usr/bin/env bash
# deploy.sh
# ==========
# Deploy the RiskPulse CDK stack to AWS.
#
# PREREQUISITES:
#   - AWS CLI configured (aws sts get-caller-identity)
#   - CDK bootstrapped in target account/region (cdk bootstrap)
#   - Python 3.9+ with CDK requirements: pip install -r infra/requirements.txt
#   - shard-router-layer.jar built and published (run scripts/build.sh first)
#
# USAGE:
#   # Full deploy (after build.sh):
#   bash scripts/deploy.sh --layer-arn arn:aws:lambda:us-east-1:123456789012:layer:riskpulse-shard-router:1
#
#   # Deploy with explicit account/region:
#   bash scripts/deploy.sh --layer-arn <arn> --account 123456789012 --region us-east-1
#
#   # Diff only (preview changes):
#   bash scripts/deploy.sh --layer-arn <arn> --diff-only
#
#   # Destroy (teardown all resources):
#   bash scripts/deploy.sh --destroy

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
INFRA_DIR="$ROOT_DIR/infra"

LAYER_ARN=""
ACCOUNT="${CDK_DEFAULT_ACCOUNT:-}"
REGION="${CDK_DEFAULT_REGION:-us-east-1}"
DIFF_ONLY=false
DESTROY=false

# Parse arguments
while [[ $# -gt 0 ]]; do
    case "$1" in
        --layer-arn) LAYER_ARN="$2"; shift 2 ;;
        --account) ACCOUNT="$2"; shift 2 ;;
        --region) REGION="$2"; shift 2 ;;
        --diff-only) DIFF_ONLY=true; shift ;;
        --destroy) DESTROY=true; shift ;;
        *) echo "Unknown argument: $1"; exit 1 ;;
    esac
done

echo "========================================="
echo "  RiskPulse CDK Deploy"
echo "========================================="
echo "  Region:    $REGION"
echo "  Account:   ${ACCOUNT:-<from AWS CLI>}"
echo "  Layer ARN: ${LAYER_ARN:-<not set -- using CDK default>}"
echo ""

# Verify CDK is installed
if ! command -v cdk &>/dev/null; then
    echo "ERROR: AWS CDK CLI not found. Install with: npm install -g aws-cdk"
    exit 1
fi

# Verify AWS credentials
echo "Verifying AWS credentials..."
aws sts get-caller-identity --query 'Arn' --output text
echo ""

cd "$INFRA_DIR"

# Set environment
export CDK_DEFAULT_REGION="$REGION"
[[ -n "$ACCOUNT" ]] && export CDK_DEFAULT_ACCOUNT="$ACCOUNT"

CDK_CONTEXT_ARGS=()
[[ -n "$LAYER_ARN" ]] && CDK_CONTEXT_ARGS+=(
    "--parameters" "RiskPulseStack:ShardRouterLayerArn=$LAYER_ARN"
)

if [[ "$DESTROY" == "true" ]]; then
    echo "DESTROYING RiskPulse stack..."
    cdk destroy --force "${CDK_CONTEXT_ARGS[@]}"
    echo "Stack destroyed."
    exit 0
fi

if [[ "$DIFF_ONLY" == "true" ]]; then
    echo "Running CDK diff..."
    cdk diff "${CDK_CONTEXT_ARGS[@]}"
    exit 0
fi

echo "Deploying RiskPulse stack..."
cdk deploy \
    --require-approval never \
    --outputs-file "$ROOT_DIR/build/cdk-outputs.json" \
    "${CDK_CONTEXT_ARGS[@]}"

echo ""
echo "Deploy complete. Stack outputs:"
cat "$ROOT_DIR/build/cdk-outputs.json" | python3 -c "
import json, sys
outputs = json.load(sys.stdin)
for stack, vals in outputs.items():
    for k, v in vals.items():
        print(f'  {k}: {v}')
"
echo ""
echo "Next steps:"
echo "  - Smoke-test the deployment end to end:"
echo "      python3 scripts/loadgen.py --from-outputs build/cdk-outputs.json --smoke"
echo "  - Or POST a single event manually:"
echo "      EVENTS_URL=\$(python3 -c \"import json; d=json.load(open('build/cdk-outputs.json')); print(list(d.values())[0]['EventsApiUrl'].rstrip('/'))\")"
echo "      curl -X POST \"\$EVENTS_URL/events\" -H 'Content-Type: application/json' \\"
echo "        -d '{\"user_id\":\"test-1\",\"amount\":49.99,\"device_id\":\"device-abc\",\"merchant_id\":\"merchant-1\"}'"
echo "  - Subscribe to SNS alerts:"
echo "      aws sns subscribe --protocol email --notification-endpoint <your-email> \\"
echo "        --topic-arn \$(aws sns list-topics --query \"Topics[?contains(TopicArn, 'riskpulse-alerts')].TopicArn\" --output text)"
