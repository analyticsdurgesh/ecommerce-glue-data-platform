#!/usr/bin/env bash
# One-time setup, run with an identity that may create IAM roles.
#   scripts/bootstrap.sh <existing-aws-profile> [alert-email]
# Creates the roles with CloudFormation, then adds a local "ecommerce-dev" profile that assumes the
# least-privilege developer role. No new access keys are created.
set -euo pipefail
cd "$(dirname "$0")/.."
BASE="${1:?usage: scripts/bootstrap.sh <existing-aws-profile> [alert-email]}"; EMAIL="${2:-}"
cfg() { .venv/bin/python -c "import sys; sys.path.insert(0,'scripts'); from aws_common import load_config as c; print(c()$1)"; }
REGION=$(cfg "['aws']['region']"); BUCKET=$(cfg "['s3']['bucket']"); DEV=ecommerce-dev; STACK=ecommerce-etl-bootstrap

ARN=$(aws sts get-caller-identity --profile "$BASE" --query Arn --output text)
echo "Signed in as $ARN"
case "$ARN" in
  *:user/*) ;;
  *) echo "Expected an IAM user. The root user and SSO sessions cannot be used as the trusted principal here."; exit 1;;
esac
aws cloudformation deploy --profile "$BASE" --region "$REGION" --stack-name "$STACK" \
  --template-file infrastructure/bootstrap.yaml --capabilities CAPABILITY_NAMED_IAM --no-fail-on-empty-changeset \
  --parameter-overrides BucketName="$BUCKET" DeveloperPrincipalArn="$ARN" AlertEmail="$EMAIL"
ROLE=$(aws cloudformation describe-stacks --profile "$BASE" --region "$REGION" --stack-name "$STACK" \
  --query "Stacks[0].Outputs[?OutputKey=='DeveloperRoleArn'].OutputValue" --output text)
aws configure set role_arn "$ROLE" --profile "$DEV"
aws configure set source_profile "$BASE" --profile "$DEV"
aws configure set region "$REGION" --profile "$DEV"
echo "Profile $DEV now assumes $ROLE"
for i in 1 2 3 4 5 6; do aws sts get-caller-identity --profile "$DEV" && exit 0; sleep 5; done
echo "The new role is not usable yet. Wait a minute, then run: aws sts get-caller-identity --profile $DEV"; exit 1
